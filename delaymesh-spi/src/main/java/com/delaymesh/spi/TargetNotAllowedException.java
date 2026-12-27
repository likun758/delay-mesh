// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

/** The target in a {@code sink_config} is outside of the allowed range. */
public class TargetNotAllowedException extends InvalidConfigException {
    /**
     * Creates the exception.
     *
     * @param message the reason. It is shown to the caller and must not contain the target
     */
    public TargetNotAllowedException(String message) {
        super(message);
    }
}
