// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.controller.LeaderTargets.Count;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class LeaderTargetsTest {
    /** Tries all targets, in the order of preference. */
    private static final class Search {
        private final List<Count> counts;
        private final int active;
        private final int total;
        private List<Count> best;
        private int fewestMoves = Integer.MAX_VALUE;

        Search(List<Count> counts) {
            this.counts = counts;
            active = counts.stream().mapToInt(Count::active).sum();
            total = active + counts.stream().mapToInt(Count::retiring).sum();
        }

        void run(List<Count> chosen, int activeLeft, int totalLeft) {
            int nodes = counts.size();
            if (chosen.size() == nodes) {
                int moves = 0;
                for (int i = 0; i < nodes; i++) {
                    moves += counts.get(i).surplusOver(chosen.get(i));
                }
                if (activeLeft == 0 && totalLeft == 0 && moves < fewestMoves) {
                    fewestMoves = moves;
                    best = List.copyOf(chosen);
                }
                return;
            }
            for (int nodeTotal = (total + nodes - 1) / nodes;
                    nodeTotal >= total / nodes;
                    nodeTotal--) {
                for (int nodeActive = (active + nodes - 1) / nodes;
                        nodeActive >= active / nodes;
                        nodeActive--) {
                    if (nodeActive <= nodeTotal) {
                        chosen.add(new Count(nodeActive, nodeTotal - nodeActive));
                        run(chosen, activeLeft - nodeActive, totalLeft - nodeTotal);
                        chosen.removeLast();
                    }
                }
            }
        }

        List<Count> result() {
            run(new ArrayList<>(), active, total);
            return best;
        }
    }

    @Test
    void findsTheBestOfAllTargets() {
        Random random = new Random(11);
        for (int i = 0; i < 3_000; i++) {
            List<Count> counts = new ArrayList<>();
            int nodes = 1 + random.nextInt(5);
            for (int node = 0; node < nodes; node++) {
                counts.add(new Count(random.nextInt(6), random.nextInt(4)));
            }
            assertEquals(
                    new Search(counts).result(), LeaderTargets.choose(counts), counts::toString);
        }
    }

    @Test
    void isFastEnoughForALargeCluster() {
        List<Count> counts = new ArrayList<>();
        for (int node = 0; node < 100; node++) {
            counts.add(new Count(node % 7, node % 3));
        }
        List<Count> targets = LeaderTargets.choose(counts);
        assertEquals(
                counts.stream().mapToInt(Count::active).sum(),
                targets.stream().mapToInt(Count::active).sum());
        Comparator<Count> byTotal = Comparator.comparingInt(c -> c.active() + c.retiring());
        Count most = targets.stream().max(byTotal).orElseThrow();
        Count fewest = targets.stream().min(byTotal).orElseThrow();
        assertEquals(1, most.active() + most.retiring() - fewest.active() - fewest.retiring());
    }
}
