// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;

/**
 * How to reach ETCD.
 *
 * @param endpoints at least one address with the format {@code http://host:port}
 * @param username nullable, but only together with the password
 * @param password nullable, but only together with the user name
 */
public record EtcdConfig(List<String> endpoints, String username, String password) {
    private static final int MAX_PORT = 65_535;

    /**
     * @throws IllegalArgumentException if a value is not valid
     */
    public EtcdConfig {
        if (endpoints == null || endpoints.isEmpty()) {
            throw new IllegalArgumentException("at least one endpoint of ETCD is required");
        }
        if (!endpoints.stream().allMatch(EtcdConfig::isValid)) {
            // Without the endpoint: someone may have put a password into it.
            throw new IllegalArgumentException(
                    "an endpoint of ETCD does not have the format http://host:port");
        }
        endpoints = List.copyOf(endpoints);
        if ((username == null) != (password == null)) {
            throw new IllegalArgumentException(
                    "the user name and the password of ETCD must be set together");
        }
        if (username != null && (username.isEmpty() || password.isEmpty())) {
            throw new IllegalArgumentException(
                    "the user name and the password of ETCD must not be empty");
        }
    }

    private static boolean isValid(String endpoint) {
        if (endpoint == null) {
            return false;
        }
        try {
            URI uri = new URI(endpoint);
            return uri.getHost() != null
                    && uri.getPort() > 0
                    && uri.getPort() <= MAX_PORT
                    && endpoint.equals("http://" + uri.getHost() + ":" + uri.getPort());
        } catch (URISyntaxException e) {
            return false;
        }
    }

    @Override
    public String toString() {
        return "EtcdConfig[endpoints=" + endpoints + "]";
    }
}
