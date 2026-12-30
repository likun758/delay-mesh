// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import java.util.Set;

/**
 * Who may use the APIs.
 *
 * @param business the tokens for {@code /api/v1}
 * @param admin the tokens for {@code /admin/v1}
 * @param adminOrigins the web pages that may use {@code /admin/v1}, such as {@code
 *     https://console.example}, exactly as browsers write them
 */
public record ApiAccess(AccessTokens business, AccessTokens admin, Set<String> adminOrigins) {
    public ApiAccess {
        adminOrigins = Set.copyOf(adminOrigins);
    }
}
