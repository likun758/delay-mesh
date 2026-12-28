// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** The health checks on the management port. */
@RestController
final class HealthController {
    /** The process is alive. */
    record Health(String status) {}

    /** The node can process requests. */
    record Ready(String status) {}

    /** The node should get no requests at the moment. */
    record NotReady(String status, List<Readiness.Reason> reasons) {}

    private final Readiness readiness;

    HealthController(Readiness readiness) {
        this.readiness = readiness;
    }

    @GetMapping("/health")
    Health health() {
        return new Health("up");
    }

    @GetMapping("/ready")
    ResponseEntity<Record> ready() {
        List<Readiness.Reason> reasons = readiness.reasons();
        return reasons.isEmpty()
                ? ResponseEntity.ok(new Ready("ready"))
                : ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                        .body(new NotReady("not_ready", reasons));
    }
}
