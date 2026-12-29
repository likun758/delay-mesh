// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.Write;
import java.util.List;
import java.util.Map;

/**
 * A transaction of the Controller. Its conditions cover every key that is written, but not the
 * term.
 *
 * @param descriptions what it does, one line for each time wheel
 * @param switchovers what has to be remembered about the time wheels that get a new Leader
 */
record Change(
        List<String> descriptions,
        List<Condition> conditions,
        List<Write> writes,
        Map<String, Switchover> switchovers) {
    Change {
        descriptions = List.copyOf(descriptions);
        conditions = List.copyOf(conditions);
        writes = List.copyOf(writes);
        switchovers = Map.copyOf(switchovers);
    }
}
