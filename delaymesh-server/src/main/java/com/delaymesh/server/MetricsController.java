// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** The metrics on the management port, for Prometheus. */
@RestController
final class MetricsController {

    private static final MediaType TEXT_FORMAT =
            MediaType.parseMediaType("text/plain;version=0.0.4;charset=utf-8");

    private final NodeMetrics metrics;

    MetricsController(NodeMetrics metrics) {
        this.metrics = metrics;
    }

    @GetMapping("/metrics")
    ResponseEntity<String> metrics() {
        return ResponseEntity.ok().contentType(TEXT_FORMAT).body(metrics.scrape());
    }
}
