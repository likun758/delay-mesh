// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.List;

/** Receives the changes of a watch, one call after the other, in a thread of its own. */
public interface WatchHandler {
    /**
     * Something has changed. Revisions only increase, and all changes of a revision are reported in
     * one call.
     *
     * @param puts the keys that were created or changed
     * @param deletes the keys that were deleted
     */
    void onChanges(long revision, List<EtcdEntry> puts, List<String> deletes);

    /**
     * The watch has ended and changes may be missing, so everything has to be read again. The
     * connection was lost, the revisions are not available any more, more than 1,000 changes were
     * waiting for this handler, or something else went wrong. It is the last call.
     */
    void onEnded();
}
