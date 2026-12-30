// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.RedeliverResult;

/**
 * The operations that the Leader of a time wheel executes. Both the local execution and the call to
 * another node implement it.
 *
 * <p>All methods throw {@link LeaderRejectedException} if the Leader rejects the operation. A call
 * to another node also throws {@link LeaderCallException}. Both exceptions tell whether the
 * operation may have been executed all the same.
 */
public interface LeaderOperations {
    /** Creates a message. */
    CreateResult create(CreateCommand command);

    /** Cancels a message. */
    CancelResult cancel(MessageRef ref);

    /** Returns a failed message to {@code pending}, due immediately. */
    RedeliverResult redeliver(MessageRef ref);
}
