// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;

class TrialFailureTest {

    @Test
    void failsOnPurpose() {
        fail("The build job has to reject this pull request");
    }
}
