// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** No sink has the requested type. */
public class UnsupportedSinkException extends RuntimeException {
    public UnsupportedSinkException(String sinkType) {
        super("unsupported sink_type: " + sinkType);
    }
}
