// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import java.util.ArrayList;
import java.util.List;

/**
 * How many time wheels each node should lead, so that as few as possible have to move.
 *
 * <p>Both the number of all and the number of the active time wheels of a node are the average of
 * all nodes, rounded up or down. Which nodes get the larger number is what this chooses: first the
 * smallest number of moves, then the first nodes keep more.
 */
final class LeaderTargets {
    /** More than any number of moves, and small enough to be added. */
    private static final int IMPOSSIBLE = Integer.MAX_VALUE / 4;

    /**
     * The time wheels of one node.
     *
     * @param active those that receive new messages
     * @param retiring the others
     */
    record Count(int active, int retiring) {
        private int total() {
            return active + retiring;
        }

        /** Returns how many have to leave the node to reach a target. */
        int surplusOver(Count target) {
            return Math.max(0, active - target.active) + Math.max(0, retiring - target.retiring);
        }
    }

    private final List<Count> counts;

    /** The target of a node with nothing more: the averages, rounded down. */
    private final Count smallest;

    /** How many nodes have one more in all, and one more that is active. */
    private final int largerTotals;

    private final int largerActives;

    /**
     * The fewest moves for all nodes from an index on, by the index, by how many of them get the
     * larger total, and by how many of them get the larger number of active time wheels.
     */
    private final int[][][] fewestMoves;

    private LeaderTargets(List<Count> counts) {
        this.counts = counts;
        int nodes = counts.size();
        int active = counts.stream().mapToInt(Count::active).sum();
        int total = counts.stream().mapToInt(Count::total).sum();
        smallest = new Count(active / nodes, total / nodes - active / nodes);
        largerTotals = total % nodes;
        largerActives = active % nodes;
        fewestMoves = new int[nodes + 1][largerTotals + 1][largerActives + 1];
    }

    /**
     * Returns the target of each node.
     *
     * @param counts what the nodes lead now, sorted by the node ID. At least one node
     */
    static List<Count> choose(List<Count> counts) {
        LeaderTargets targets = new LeaderTargets(counts);
        targets.calculate();
        return targets.collect();
    }

    private Count target(int moreTotal, int moreActive) {
        return new Count(
                smallest.active() + moreActive, smallest.retiring() + moreTotal - moreActive);
    }

    /** Returns the fewest moves if a node gets this target, for it and all nodes after it. */
    private int moves(int node, int totals, int actives, int moreTotal, int moreActive) {
        Count target = target(moreTotal, moreActive);
        if (moreTotal > totals || moreActive > actives || target.retiring() < 0) {
            return IMPOSSIBLE;
        }
        int others = fewestMoves[node + 1][totals - moreTotal][actives - moreActive];
        return others == IMPOSSIBLE ? IMPOSSIBLE : others + counts.get(node).surplusOver(target);
    }

    private void calculate() {
        int nodes = counts.size();
        for (int totals = 0; totals <= largerTotals; totals++) {
            for (int actives = 0; actives <= largerActives; actives++) {
                fewestMoves[nodes][totals][actives] = totals == 0 && actives == 0 ? 0 : IMPOSSIBLE;
            }
        }
        for (int node = nodes - 1; node >= 0; node--) {
            for (int totals = 0; totals <= largerTotals; totals++) {
                for (int actives = 0; actives <= largerActives; actives++) {
                    int fewest = IMPOSSIBLE;
                    for (int choice = 0; choice < 4; choice++) {
                        fewest =
                                Math.min(
                                        fewest,
                                        moves(node, totals, actives, choice / 2, choice % 2));
                    }
                    fewestMoves[node][totals][actives] = fewest;
                }
            }
        }
    }

    private List<Count> collect() {
        List<Count> targets = new ArrayList<>();
        int totals = largerTotals;
        int actives = largerActives;
        for (int node = 0; node < counts.size(); node++) {
            int fewest = fewestMoves[node][totals][actives];
            // The largest target first.
            int choice = 3;
            while (moves(node, totals, actives, choice / 2, choice % 2) != fewest) {
                choice--;
            }
            targets.add(target(choice / 2, choice % 2));
            totals -= choice / 2;
            actives -= choice % 2;
        }
        return targets;
    }
}
