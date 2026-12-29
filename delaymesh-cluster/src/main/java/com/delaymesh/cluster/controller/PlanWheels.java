// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.Comparator;

/** What the rules have in common. */
final class PlanWheels {
    /** The order in which time wheels are created: 2 comes before 10. */
    static final Comparator<PlanWheel> BY_NUMBER =
            Comparator.<PlanWheel>comparingInt(wheel -> wheel.twId().length())
                    .thenComparing(PlanWheel::twId);

    private PlanWheels() {}

    /** Returns whether it receives new messages, or will do so soon. */
    static boolean isActive(PlanWheel wheel) {
        return wheel.lifecycle() == TimeWheelLifecycle.ACTIVE || isCreating(wheel);
    }

    static boolean isCreating(PlanWheel wheel) {
        return wheel.lifecycle() == TimeWheelLifecycle.CREATING;
    }

    static boolean isHandedOver(PlanWheel wheel) {
        return wheel.switching() && wheel.planned();
    }
}
