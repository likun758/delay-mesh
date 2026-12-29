// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** The cluster does not have the expected number of nodes, or not all of them are ready. */
public class NodeCountMismatchException extends Exception {
    private final int actual;

    /**
     * @param actual how many nodes are ready
     */
    public NodeCountMismatchException(int actual) {
        this.actual = actual;
    }

    /** Returns how many nodes are ready. */
    public int actual() {
        return actual;
    }
}
