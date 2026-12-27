// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** The Leader of a time wheel in one epoch. */
public record Leadership(
        String twId, NodeEndpoint leader, long epoch, TimeWheelLifecycle lifecycle) {}
