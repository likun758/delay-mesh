// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.util.Arrays;
import java.util.Locale;
import java.util.Optional;

/** How Redis is deployed. */
enum RedisMode {
    STANDALONE,
    SENTINEL,
    CLUSTER;

    static Optional<RedisMode> of(String value) {
        return Arrays.stream(values())
                .filter(mode -> mode.name().toLowerCase(Locale.ROOT).equals(value))
                .findFirst();
    }
}
