// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.net.spi.InetAddressResolver;
import java.net.spi.InetAddressResolver.LookupPolicy;
import java.net.spi.InetAddressResolverProvider;
import java.security.Security;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/** Resolves the names of the tests for the whole JVM, so that no sink needs a hook for it. */
public final class Names extends InetAddressResolverProvider {
    /** Returns the addresses of a name. */
    interface Answer {
        List<String> get() throws UnknownHostException;
    }

    static {
        // Otherwise a second lookup of a name would return the answer to the first one.
        Security.setProperty("networkaddress.cache.ttl", "0");
        Security.setProperty("networkaddress.cache.negative.ttl", "0");
    }

    private static final Map<String, Answer> ANSWERS = new ConcurrentHashMap<>();

    static void set(String name, Answer answer) {
        ANSWERS.put(name, answer);
    }

    static void set(String name, String... addresses) {
        set(name, () -> List.of(addresses));
    }

    @Override
    public String name() {
        return "acceptance";
    }

    @Override
    public InetAddressResolver get(Configuration configuration) {
        InetAddressResolver system = configuration.builtinResolver();
        return new InetAddressResolver() {
            @Override
            public Stream<InetAddress> lookupByName(String host, LookupPolicy policy)
                    throws UnknownHostException {
                Answer answer = ANSWERS.get(host);
                if (answer == null) {
                    if (host.endsWith(".test")) {
                        throw new UnknownHostException(host);
                    }
                    return system.lookupByName(host, policy);
                }
                List<InetAddress> found = new java.util.ArrayList<>();
                for (String address : answer.get()) {
                    // A literal, which is not looked up.
                    found.add(
                            InetAddress.getByAddress(
                                    host, InetAddress.getByName(address).getAddress()));
                }
                return found.stream();
            }

            @Override
            public String lookupByAddress(byte[] address) throws UnknownHostException {
                return system.lookupByAddress(address);
            }
        };
    }
}
