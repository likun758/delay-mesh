// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.example;

/** Has a type that is not allowed. */
public class WronglyNamedSink extends FileSink {
    @Override
    public String type() {
        return "Example_File";
    }
}
