// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.ScoredValue;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Reads the members of a sorted set in the order of their scores, page by page.
 *
 * <p>A page starts at the last score of the page before, not at an offset: when members are removed
 * in the meantime, the others move forward and would be skipped.
 */
final class PageCursor {
    private final String key;
    private final long max;
    private final int pageSize;

    private long min;
    private int size;

    /** Members with the score {@code min} that have been returned already. */
    private final Set<String> seen = new HashSet<>();

    private boolean finished;

    /**
     * @param min the lowest score, inclusive
     * @param max the highest score, inclusive
     */
    PageCursor(String key, long min, long max, int pageSize) {
        this.key = key;
        this.min = min;
        this.max = max;
        this.pageSize = pageSize;
        size = pageSize;
    }

    boolean isFinished() {
        return finished;
    }

    RedisRequest<List<ScoredValue<String>>> nextPage() {
        return RedisRequest.zrangebyscore(key, min, max, size);
    }

    /** Moves on, and returns the members of the page that were not in an earlier one. */
    List<ScoredValue<String>> accept(List<ScoredValue<String>> page) {
        List<ScoredValue<String>> added = new ArrayList<>();
        for (ScoredValue<String> member : page) {
            if (!seen.contains(member.getValue())) {
                added.add(member);
            }
        }
        if (page.size() < size) {
            finished = true;
            return added;
        }
        long last = (long) page.getLast().getScore();
        if (last == min) {
            // The same page would be read forever.
            size *= 2;
        } else {
            min = last;
            size = pageSize;
            seen.clear();
        }
        for (ScoredValue<String> member : page) {
            if ((long) member.getScore() == min) {
                seen.add(member.getValue());
            }
        }
        return added;
    }
}
