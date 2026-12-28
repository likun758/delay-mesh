// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.HashRing;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class HashRingRouterTest {
    private static final List<String> TWELVE =
            IntStream.rangeClosed(1, 12).mapToObj(Integer::toString).toList();

    private final Fixture fixture = new Fixture();
    private final HashRingRouter router = new HashRingRouter(fixture.cluster);

    @Test
    void positionsAreStable() {
        assertEquals("8df36cd4a027100a", Long.toHexString(VirtualNodes.position("1#0")));
        assertEquals("f5d6a73796e75c4e", Long.toHexString(VirtualNodes.position("12#511")));
        assertEquals(
                "bdecee72dc466e9a", Long.toHexString(VirtualNodes.position("7312094817263616")));
        fixture.cluster.setRing(new HashRing(1, TWELVE));
        assertEquals(Optional.of("10"), router.select(7312094817263616L, Set.of()));
    }

    @Test
    void distributesEvenly() {
        VirtualNodes nodes = new VirtualNodes(new HashRing(1, TWELVE));
        Map<String, Integer> counts = new HashMap<>();
        for (long id = 0; id < 200_000; id++) {
            counts.merge(nodes.select(id << 22, Set.of()).orElseThrow(), 1, Integer::sum);
        }
        assertEquals(12, counts.size());
        counts.values().forEach(count -> assertTrue(count <= 1.15 * 200_000 / 12));
    }

    @Test
    void skipsWhatIsExcluded() {
        fixture.cluster.setRing(new HashRing(1, List.of("1", "2", "3")));
        Set<String> excluded = new HashSet<>();
        for (int i = 0; i < 3; i++) {
            assertTrue(excluded.add(router.select(42, excluded).orElseThrow()));
        }
        assertEquals(Optional.empty(), router.select(42, excluded));
    }

    @Test
    void followsTheCurrentRing() {
        assertEquals(Optional.empty(), router.select(42, Set.of()));
        fixture.cluster.setRing(new HashRing(1, List.of("1")));
        assertEquals(Optional.of("1"), router.select(42, Set.of()));
        fixture.cluster.setRing(new HashRing(2, List.of("2")));
        assertEquals(Optional.of("2"), router.select(42, Set.of()));
    }

    @Test
    void readsTheTimeWheelOfAMessageFromItsId() {
        assertEquals("9", router.resolve("9-42").twId());
    }
}
