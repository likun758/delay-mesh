// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class CommonModelTest {

    @Test
    void theTextOfARequestHasNeitherPayloadNorSinkConfig() {
        SubmitRequest request =
                new SubmitRequest(null, 5L, "test", "secret", new byte[] {42}, null, null, null);
        assertEquals("SubmitRequest[sinkType=test]", request.toString());
    }

    @Test
    void theHashRingCopiesItsList() {
        List<String> twIds = new ArrayList<>(List.of("1", "2"));
        HashRing ring = new HashRing(1, twIds);
        twIds.clear();
        assertEquals(List.of("1", "2"), ring.twIds());
    }

    @Test
    void exceptionsHaveACodeAndAMessage() {
        DelayMeshException e = new DelayMeshException(ErrorCode.MESSAGE_NOT_FOUND, "not found");
        assertEquals(ErrorCode.MESSAGE_NOT_FOUND, e.code());
        assertEquals("not found", e.getMessage());
        assertEquals("unsupported sink_type: x", new UnsupportedSinkException("x").getMessage());
    }
}
