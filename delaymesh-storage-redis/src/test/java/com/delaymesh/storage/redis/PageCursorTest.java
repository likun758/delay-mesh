// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.lettuce.core.ScoredValue;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class PageCursorTest {
    private static final int PAGE = 10;

    /** Answers like ZRANGEBYSCORE: ordered by score, then by member. */
    private final Map<String, Long> set = new HashMap<>();

    private int pages;

    private List<String> readAll(long min, long max, Consumer<Integer> beforePage) {
        PageCursor cursor = new PageCursor("key", min, max, PAGE);
        List<String> found = new ArrayList<>();
        while (!cursor.isFinished()) {
            beforePage.accept(++pages);
            assertTrue(pages < 1_000, "does not advance");
            // The arguments are key, min, max, WITHSCORES, LIMIT, 0, count.
            String[] args = cursor.nextPage().getArgs().toCommandString().split(" ");
            cursor.accept(page(Long.parseLong(args[1]), max, Integer.parseInt(args[6])))
                    .forEach(member -> found.add(member.getValue()));
        }
        return found;
    }

    private List<ScoredValue<String>> page(long min, long max, int count) {
        return set.entrySet().stream()
                .filter(e -> e.getValue() >= min && e.getValue() <= max)
                .sorted(
                        Map.Entry.<String, Long>comparingByValue()
                                .thenComparing(Comparator.comparing(Map.Entry::getKey)))
                .limit(count)
                .map(e -> ScoredValue.just(e.getValue(), e.getKey()))
                .toList();
    }

    private List<String> add(int from, int to, long score) {
        List<String> added =
                IntStream.range(from, to).mapToObj(i -> String.format("m%04d", i)).toList();
        added.forEach(member -> set.put(member, score));
        return added;
    }

    @Test
    void readsNothing() {
        assertEquals(List.of(), readAll(0, 100, page -> {}));
        assertEquals(1, pages);
    }

    @Test
    void readsEachMemberOnceInOrder() {
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            expected.addAll(add(i, i + 1, i / 3));
        }
        assertEquals(expected, readAll(0, 100, page -> {}));
    }

    @Test
    void readsManyMembersWithTheSameScore() {
        List<String> expected = new ArrayList<>(add(0, 5, 1));
        expected.addAll(add(5, 205, 2));
        expected.addAll(add(205, 230, 3));
        assertEquals(expected, readAll(0, 100, page -> {}));
    }

    @Test
    void readsManyMembersWithTheLowestScore() {
        assertEquals(add(0, 95, 7), readAll(7, 7, page -> {}));
    }

    @Test
    void doesNotSkipMembersWhenOthersAreRemoved() {
        List<String> removed = add(0, 20, 1);
        List<String> others = add(20, 100, 2);
        List<String> found =
                readAll(
                        0,
                        100,
                        page -> {
                            if (page == 2) {
                                removed.forEach(set::remove);
                            }
                        });
        assertEquals(others, found.subList(PAGE, found.size()));
    }
}
