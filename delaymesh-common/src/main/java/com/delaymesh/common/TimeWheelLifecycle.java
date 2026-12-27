// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** The stages in the life of a time wheel. Only an active one is part of the hash ring. */
public enum TimeWheelLifecycle {
    CREATING,
    ACTIVE,
    RETIRING,
    DELETING
}
