// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** What a mirror shows at one moment. */
record MirrorState(EtcdSnapshot snapshot, boolean connected) {}
