// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.api.ApiConfiguration;
import java.util.Map;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

/** The HTTP part of a node. All other objects are created by {@link Node}. */
@Configuration(proxyBeanMethods = false)
@EnableAutoConfiguration
@Import(ApiConfiguration.class)
class ServerConfiguration {
    @Bean
    HealthController healthController(Readiness readiness) {
        return new HealthController(readiness);
    }

    @Bean
    MetricsController metricsController(NodeMetrics metrics) {
        return new MetricsController(metrics);
    }

    /**
     * Sets what a node relies on, so that the environment cannot change it. The port of the web
     * server is the management port, because it is opened first and closed last; {@link
     * BusinessPort} is added to it.
     */
    static void setManagementPort(ConfigurableEnvironment environment, int port) {
        Map<String, Object> properties =
                Map.of(
                        "server.port",
                        port,
                        // BusinessPort waits for the running requests, and only for those.
                        "server.shutdown",
                        "immediate",
                        "spring.threads.virtual.enabled",
                        true,
                        // These would read a body, partly without a limit, before the controllers.
                        "spring.mvc.formcontent.filter.enabled",
                        false,
                        "spring.mvc.hiddenmethod.filter.enabled",
                        false,
                        "spring.servlet.multipart.enabled",
                        false,
                        "spring.mvc.log-request-details",
                        false);
        environment
                .getPropertySources()
                .addFirst(new MapPropertySource("delaymesh-web-server", properties));
    }
}
