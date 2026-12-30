// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

/**
 * What a node tells about itself.
 *
 * @param tracesUrl where traces are sent, null if they are not exported
 * @param samplingRatio the part of the new traces that are exported, from 0 to 1
 * @param metricsEnabled whether there are any metrics
 */
record TelemetrySettings(String tracesUrl, double samplingRatio, boolean metricsEnabled) {}
