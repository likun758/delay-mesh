// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.MoveLeader;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanInput;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanNode;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import com.delaymesh.cluster.controller.LeaderTargets.Count;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Moves Leaders from the nodes with too many to those with too few, separately for the time wheels
 * that receive new messages and for the others. Every move brings the cluster one step closer to
 * the targets. Used for a single calculation. All nodes have to be ready.
 */
final class LeaderBalance {
    private static final int MAX_HANDOVERS = 2;
    private static final long PAUSE_MILLIS = Duration.ofSeconds(60).toMillis();

    private final PlanInput input;

    /** Sorted. The lists of numbers have the same order. */
    private final List<String> nodes;

    /** How many active and other time wheels each node has too many, negative if too few. */
    private final int[] surplusActive;

    private final int[] surplusRetiring;

    LeaderBalance(PlanInput input) {
        this.input = input;
        nodes = input.nodes().stream().map(PlanNode::nodeId).sorted().toList();
        List<Count> counts = nodes.stream().map(this::count).toList();
        List<Count> targets = LeaderTargets.choose(counts);
        surplusActive = new int[nodes.size()];
        surplusRetiring = new int[nodes.size()];
        for (int i = 0; i < nodes.size(); i++) {
            surplusActive[i] = counts.get(i).active() - targets.get(i).active();
            surplusRetiring[i] = counts.get(i).retiring() - targets.get(i).retiring();
        }
    }

    private Count count(String nodeId) {
        List<PlanWheel> led =
                input.wheels().stream().filter(wheel -> nodeId.equals(wheel.leader())).toList();
        int active = (int) led.stream().filter(PlanWheels::isActive).count();
        return new Count(active, led.size() - active);
    }

    private int[] surplusOf(PlanWheel wheel) {
        return PlanWheels.isActive(wheel) ? surplusActive : surplusRetiring;
    }

    boolean isReached() {
        for (int i = 0; i < nodes.size(); i++) {
            if (surplusActive[i] != 0 || surplusRetiring[i] != 0) {
                return false;
            }
        }
        return true;
    }

    /** Returns what can begin now. May be empty although the balance is not reached. */
    List<Change> moves() {
        long running = input.wheels().stream().filter(PlanWheels::isHandedOver).count();
        List<PlanWheel> movable =
                new ArrayList<>(input.wheels().stream().filter(this::mayMove).toList());
        List<Change> moves = new ArrayList<>();
        while (running + moves.size() < MAX_HANDOVERS) {
            Optional<Move> next = best(movable);
            if (next.isEmpty()) {
                break;
            }
            Move move = next.get();
            movable.remove(move.wheel());
            int[] surplus = surplusOf(move.wheel());
            surplus[nodes.indexOf(move.wheel().leader())]--;
            surplus[nodes.indexOf(move.target())]++;
            moves.add(new MoveLeader(move.wheel().twId(), move.target()));
        }
        return moves;
    }

    private boolean mayMove(PlanWheel wheel) {
        return nodes.contains(wheel.leader())
                && !wheel.switching()
                && (wheel.lastMovedAt() == null
                        || input.now() - wheel.lastMovedAt() >= PAUSE_MILLIS);
    }

    private record Move(PlanWheel wheel, String target) {
        /** Its Follower is where it would go anyway if its Leader failed. */
        boolean isToFollower() {
            return target.equals(wheel.follower());
        }
    }

    private Optional<Move> best(List<PlanWheel> movable) {
        return movable.stream()
                .filter(wheel -> surplusOf(wheel)[nodes.indexOf(wheel.leader())] > 0)
                .flatMap(wheel ->
                        nodes.stream()
                                .filter(nodeId -> surplusOf(wheel)[nodes.indexOf(nodeId)] < 0)
                                .map(nodeId -> new Move(wheel, nodeId)))
                .min(
                        Comparator.<Move, Boolean>comparing(move -> !move.isToFollower())
                                .thenComparing(Move::wheel, PlanWheels.BY_NUMBER)
                                .thenComparing(Move::target));
    }
}
