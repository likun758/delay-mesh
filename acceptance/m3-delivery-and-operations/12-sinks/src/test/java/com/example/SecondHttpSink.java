// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.example;

/** Has the type of another sink. */
public class SecondHttpSink extends FileSink {
    @Override
    public String type() {
        return "http";
    }
}
