// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import java.util.ArrayList;
import java.util.List;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;

/** The OpenTelemetry Collector. It writes everything that it receives to its log. */
final class Collector {
    private static final String CONFIG =
            """
            receivers: {otlp: {protocols: {http: {endpoint: "0.0.0.0:4318"}}}}
            exporters: {nop: {}, debug: {verbosity: detailed, sampling_initial: 1000000}}
            service:
              telemetry: {metrics: {level: none}}
              pipelines: {traces: {receivers: [otlp], exporters: [debug]}}
            """;

    /** Printing every span would compete with the nodes that are measured. */
    private static final boolean MEASURING = System.getProperty("performance.report") != null;

    private static final GenericContainer<?> COLLECTOR =
            new GenericContainer<>("otel/opentelemetry-collector:0.143.0")
                    .withCopyToContainer(
                            Transferable.of(
                                    MEASURING ? CONFIG.replace("[debug]", "[nop]") : CONFIG),
                            "/config.yaml")
                    .withCommand("--config=/config.yaml")
                    .withExposedPorts(4318);

    static {
        COLLECTOR.start();
    }

    private Collector() {}

    static String endpoint() {
        return "http://127.0.0.1:" + COLLECTOR.getMappedPort(4318);
    }

    static String received() {
        return COLLECTOR.getLogs();
    }

    /** The text of each span that contains all the given texts. */
    static List<String> spans(String... texts) {
        List<String> found = new ArrayList<>();
        for (String span : received().split("(?m)^Span #")) {
            if (List.of(texts).stream().allMatch(span::contains)) {
                found.add(span);
            }
        }
        return found;
    }

    static void kill() {
        DockerClientFactory.lazyClient().killContainerCmd(COLLECTOR.getContainerId()).exec();
    }
}
