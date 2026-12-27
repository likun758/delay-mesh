// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

/** The {@code sink_config} of a message is invalid. */
public class InvalidConfigException extends Exception {
    /**
     * Creates the exception.
     *
     * @param message which field is invalid. It is shown to the caller and must not contain the
     *     value of the field
     */
    public InvalidConfigException(String message) {
        super(message);
    }
}
