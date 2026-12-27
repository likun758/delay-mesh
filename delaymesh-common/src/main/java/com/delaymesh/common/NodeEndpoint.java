// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** Where other nodes reach a node. */
public record NodeEndpoint(String nodeId, String host, int grpcPort) {}
