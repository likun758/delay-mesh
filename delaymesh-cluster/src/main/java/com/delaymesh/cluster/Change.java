// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.Write;
import java.util.List;

/**
 * A transaction of the Controller. Its conditions cover every key that is written, but not the
 * term.
 *
 * @param descriptions what it does, one line for each time wheel
 */
record Change(List<String> descriptions, List<Condition> conditions, List<Write> writes) {
    Change {
        descriptions = List.copyOf(descriptions);
        conditions = List.copyOf(conditions);
        writes = List.copyOf(writes);
    }
}
