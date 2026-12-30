// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class BootstrapServersTest {
    @ParameterizedTest
    @CsvSource({
        "a:1, a:1",
        "' B:2 ,\ta:1 ', 'a:1,b:2'",
        "'a:1,A:01,b:1', 'a:1,b:1'",
        "10.0.0.1:65535, 10.0.0.1:65535",
        "[2001:DB8::1]:9092, [2001:db8::1]:9092"
    })
    void theSameServersHaveTheSameId(String list, String id) {
        assertEquals(id, BootstrapServers.parse(list).id());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "s3cret",
                "s3cret:",
                "s3cret:a",
                "s3cret:0",
                "s3cret:65536",
                "s3cret:-1",
                "s3cret:1,",
                ",s3cret:1",
                "s3cret:1 b:1",
                "s3cret.:1",
                "http://s3cret:1",
                "2001:db8::1:9092",
                "[s3cret]:1",
                "[10.0.0.1]:1",
                "127.1:1",
                "2130706433:1",
                "0x7f000001:1"
            })
    void wrongEntriesAreReportedByTheirNumber(String list) {
        IllegalArgumentException e =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> BootstrapServers.parse("ok:1," + list));
        assertTrue(e.getMessage().startsWith("entry "), e.getMessage());
        assertFalse(e.getMessage().contains("s3cret"), e.getMessage());
    }
}
