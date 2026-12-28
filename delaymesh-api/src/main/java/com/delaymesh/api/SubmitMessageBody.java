// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.SubmitMessageRequest;

/**
 * The generated type shows the payload and the {@code sink_config} in its {@code toString()}, and
 * Spring logs the arguments of controllers. This one shows neither of them.
 */
final class SubmitMessageBody extends SubmitMessageRequest {
    @Override
    public String toString() {
        return "SubmitMessageBody[]";
    }
}
