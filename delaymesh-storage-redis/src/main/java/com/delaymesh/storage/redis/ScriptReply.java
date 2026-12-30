// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.MessageQueries.Position;
import com.delaymesh.spi.storage.StaleEpochException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a script has returned: first the name of the outcome, then its values.
 *
 * @param items strings and lists of strings
 */
record ScriptReply(List<Object> items) {
    String outcome() {
        return text(0);
    }

    boolean is(String outcome) {
        return outcome().equals(outcome);
    }

    String text(int index) {
        return (String) items.get(index);
    }

    /** Reads a hash, which Lua returns as a list of alternating names and values. */
    Map<String, String> hash(int index) {
        List<?> list = (List<?>) items.get(index);
        Map<String, String> hash = new LinkedHashMap<>();
        for (int i = 0; i < list.size(); i += 2) {
            hash.put((String) list.get(i), (String) list.get(i + 1));
        }
        return hash;
    }

    /** Reads members of an index with their scores, which Lua returns as a flat list. */
    List<Position> positions(int index) {
        List<?> list = (List<?>) items.get(index);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < list.size(); i += 2) {
            positions.add(
                    new Position(Long.parseLong((String) list.get(i + 1)), (String) list.get(i)));
        }
        return positions;
    }

    /** Returns this, unless the script has rejected the epoch. */
    ScriptReply requireCurrentEpoch(String twId, long epoch) {
        if (is("STALE_EPOCH")) {
            throw new StaleEpochException(twId, epoch, Long.parseLong(text(1)));
        }
        return this;
    }

    /** Leaves out the values, because they can be the content of a message. */
    @Override
    public String toString() {
        return "ScriptReply[" + outcome() + "]";
    }
}
