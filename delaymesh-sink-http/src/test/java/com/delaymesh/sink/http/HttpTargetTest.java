// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.InvalidConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class HttpTargetTest {
    @ParameterizedTest
    @CsvSource({
        "http://Example.com, http://example.com:80, example.com",
        "HTTPS://example.com?a=b, https://example.com:443, example.com",
        "http://example.com:8080/a:b@c?d=[e], http://example.com:8080, example.com",
        "http://10.0.0.1/, http://10.0.0.1:80, 10.0.0.1",
        "http://[2001:DB8:0::1]:1/, http://[2001:db8::1]:1, 2001:db8::1",
        // OkHttp connects to the IPv4 address.
        "http://[::ffff:10.0.0.1]/, http://10.0.0.1:80, 10.0.0.1",
        "http://xn--bcher-kva.example/, http://xn--bcher-kva.example:80, xn--bcher-kva.example"
    })
    void readsTheHostThatIsUsed(String url, String destination, String host) throws Exception {
        HttpTarget target = HttpTarget.parse(url);
        assertEquals(destination, target.destination());
        assertEquals(host, target.host().name());
        assertEquals(host, target.url().host());
        assertEquals(Addresses.parse(host), target.host().address());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "/s3cret",
                "s3cret.com",
                "ftp://s3cret.com/",
                "http:/s3cret.com/",
                "http:s3cret.com",
                "http://",
                "http:///s3cret",
                " http://s3cret.com/",
                "http://user@s3cret.com/",
                "http://user:s3cret@example.com/",
                "http://user:1@s3cret.com/",
                "http://s3cret.com/#",
                "http://s3cret.com#a",
                "http://s3cret.com:0/",
                "http://s3cret.com:65536/",
                "http://s3cret.com:/",
                "http://s3cret.com:a/",
                "http://s3cret.com\\@example.com/",
                "http://s3cret.com\\a",
                "http://s3cret%2ecom/",
                "http://s3cret.com./",
                "http://s3cret.com/\r\nHost: a",
                "http://[::1/",
                "http://::1/",
                "http://[s3cret]/",
                // Not valid Punycode.
                "http://xn--s3cret-\u0000/",
                "http://127.1/"
            })
    void refusesEverythingElse(String url) {
        InvalidConfigException e =
                assertThrows(InvalidConfigException.class, () -> HttpTarget.parse(url));
        assertFalse(e.getMessage().contains("s3cret"), e.getMessage());
    }

    @Test
    void theUrlIsRequired() {
        assertThrows(InvalidConfigException.class, () -> HttpTarget.parse(null));
    }
}
