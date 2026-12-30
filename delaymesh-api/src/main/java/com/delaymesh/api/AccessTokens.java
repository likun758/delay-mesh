// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The tokens that give access to one of the APIs. Only their hashes are kept. */
public final class AccessTokens {
    /** The name of the scheme does not depend on the case, the token does. */
    private static final Pattern CREDENTIALS = Pattern.compile("(?i:Bearer) +([^ ]+)");

    private final List<byte[]> hashes;

    /**
     * @param tokens empty to accept every request
     */
    public AccessTokens(List<String> tokens) {
        hashes = tokens.stream().map(AccessTokens::hash).toList();
    }

    /** Returns whether requests are checked at all. */
    public boolean areRequired() {
        return !hashes.isEmpty();
    }

    /**
     * Returns whether a request is allowed.
     *
     * @param authorization the header of this name, null if it is missing
     */
    boolean accept(String authorization) {
        if (!areRequired()) {
            return true;
        }
        Matcher credentials = CREDENTIALS.matcher(authorization == null ? "" : authorization);
        if (!credentials.matches()) {
            return false;
        }
        byte[] hash = hash(credentials.group(1));
        boolean found = false;
        for (byte[] expected : hashes) {
            // Always compares all of them, so that the time tells nothing about the tokens.
            found |= MessageDigest.isEqual(expected, hash);
        }
        return found;
    }

    private static byte[] hash(String token) {
        try {
            return MessageDigest.getInstance("SHA-256")
                    .digest(token.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // Every JDK has it.
        }
    }

    @Override
    public String toString() {
        return "AccessTokens[" + hashes.size() + "]";
    }
}
