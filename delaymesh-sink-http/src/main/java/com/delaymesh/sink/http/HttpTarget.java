// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.InvalidConfigException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import okhttp3.HttpUrl;

/**
 * A URL together with the host that OkHttp connects to.
 *
 * <p>OkHttp reads URLs like a browser: it repairs and converts them. Here, a URL has to be written
 * in a way that leaves no choice, so that the host that is checked is the one that is used.
 */
record HttpTarget(HttpUrl url, Host host) {
    /** Takes the host out. {@link Host} decides whether it is valid. */
    private static final Pattern URL =
            Pattern.compile("(?i:https?)://(\\[[^\\]]*]|[^/?:\\[]*)(:[0-9]+)?([/?].*)?");

    /**
     * @throws InvalidConfigException if the URL is not valid
     */
    static HttpTarget parse(String text) throws InvalidConfigException {
        if (text == null) {
            throw new InvalidConfigException("sink_config.url is required");
        }
        Matcher matcher = URL.matcher(text);
        if (!matcher.matches() || text.indexOf('#') >= 0) {
            throw new InvalidConfigException(
                    "sink_config.url must be http://<host> or https://<host>, optionally with a"
                            + " port, a path and a query, but without a user or a fragment");
        }
        Host written = Host.parse(matcher.group(1));
        if (written == null) {
            throw new InvalidConfigException(
                    "the host of sink_config.url must be an ASCII name, four decimal numbers"
                            + " or an IPv6 address in brackets");
        }
        HttpUrl url = HttpUrl.parse(text);
        if (url == null) {
            throw new InvalidConfigException("sink_config.url is not valid");
        }
        return new HttpTarget(url, usedHost(url, written));
    }

    private static Host usedHost(HttpUrl url, Host written) throws InvalidConfigException {
        if (written.address() != null) {
            // OkHttp shortens IPv6 addresses, and turns some of them into IPv4.
            return new Host(url.host(), Addresses.parse(url.host()));
        }
        if (!url.host().equals(written.name())) {
            throw new InvalidConfigException("the host of sink_config.url is not valid");
        }
        return written;
    }

    /** Returns the server without the path, always with the port. */
    String destination() {
        String name = host.name().contains(":") ? "[" + host.name() + "]" : host.name();
        return url.scheme() + "://" + name + ":" + url.port();
    }
}
