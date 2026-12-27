// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/**
 * This node.
 *
 * @param endpoint the address for other nodes
 * @param instanceId identifies this run of the process
 * @param workerId the part of a snowflake that is unique to this node
 */
public record LocalNode(NodeEndpoint endpoint, String instanceId, int workerId) {}
