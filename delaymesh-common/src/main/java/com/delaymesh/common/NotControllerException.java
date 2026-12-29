// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import java.util.Optional;

/** Only the Controller can do this, and this node is not the Controller. */
public class NotControllerException extends Exception {
    private final transient NodeEndpoint controller;

    /**
     * @param controller the node to ask instead, null if there is no Controller at the moment
     */
    public NotControllerException(NodeEndpoint controller) {
        this.controller = controller;
    }

    /** Returns the node to ask instead, or empty if there is no Controller at the moment. */
    public Optional<NodeEndpoint> controller() {
        return Optional.ofNullable(controller);
    }
}
