// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.spi.TargetNotAllowedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ServerPolicyTest {
    private static ServerPolicy policy(String allowed) {
        return new ServerPolicy(allowed == null ? null : BootstrapServers.parse(allowed));
    }

    @ParameterizedTest
    @CsvSource({
        ", a:1, true",
        ", 'a:1,10.0.0.1:1', true",
        ", 127.0.0.1:1, false",
        ", [::1]:1, false",
        ", [::ffff:127.0.0.1]:1, false",
        ", 'a:1,169.254.169.254:1', false",
        "' A:1 , b:1', 'b:1,a:1', true",
        "a:1, a:2, false",
        "a:1, b:1, false",
        "a:1, b.a:1, false",
        "a:1, 'a:1,b:1', false",
        "127.0.0.1:1, 127.0.0.1:1, true",
        "[::1]:1, [::1]:1, true",
        "169.254.169.254:1, 169.254.169.254:1, false",
        "[fd00:ec2::254]:1, [fd00:ec2::254]:1, false"
    })
    void theListDecides(String allowed, String servers, boolean expected) {
        boolean isAllowed = true;
        try {
            policy(allowed).check(BootstrapServers.parse(servers));
        } catch (TargetNotAllowedException e) {
            isAllowed = false;
        }
        assertEquals(expected, isAllowed);
    }

    private static boolean isAllowed(ServerPolicy policy, String address) {
        try {
            policy.check(Addresses.parse(address));
            return true;
        } catch (TargetNotAllowedException e) {
            return false;
        }
    }

    @Test
    void aNameInTheListMayBelongToThisComputer() {
        assertEquals(true, isAllowed(policy("a:1"), "127.0.0.1"));
        assertEquals(false, isAllowed(policy("a:1"), "169.254.0.1"));
        assertEquals(false, isAllowed(policy(null), "127.0.0.1"));
        assertEquals(true, isAllowed(policy(null), "10.0.0.1"));
    }
}
