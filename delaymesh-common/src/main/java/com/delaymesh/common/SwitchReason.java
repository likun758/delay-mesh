// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** Why the Leader of a time wheel changes. */
public enum SwitchReason {
    /** The former Leader is gone, or there has never been one. */
    FAILOVER,
    /** The former Leader hands over the time wheel. */
    PLANNED
}
