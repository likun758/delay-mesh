// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The time wheels that receive new messages.
 *
 * @param version increases with every change
 * @param twIds the IDs of all active time wheels
 */
public record RingRecord(long version, List<String> twIds) {
    public RingRecord {
        twIds = List.copyOf(twIds);
    }

    public String toJson() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("version", version);
        fields.put("tw_ids", twIds);
        return Json.write(fields);
    }

    /**
     * @throws IllegalArgumentException if the content is not valid
     */
    public static RingRecord parse(String json) {
        JsonFields fields = JsonFields.parse(json);
        return new RingRecord(fields.longNumber("version"), fields.strings("tw_ids"));
    }
}
