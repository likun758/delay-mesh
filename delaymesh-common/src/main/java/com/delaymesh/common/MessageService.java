// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageState;
import java.util.Optional;

/**
 * Submits, finds and cancels messages, wherever their time wheel is. Thread-safe.
 *
 * <p>Failures are reported as {@link DelayMeshException}.
 */
public interface MessageService {
    SubmitResult submit(SubmitRequest request);

    /** Returns the state of a message, or empty if it does not exist or has expired. */
    Optional<MessageState> find(String messageId);

    CancelResult cancel(String messageId);
}
