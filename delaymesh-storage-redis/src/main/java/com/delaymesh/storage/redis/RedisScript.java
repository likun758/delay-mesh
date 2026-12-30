// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** The Lua scripts. Each file describes its keys, arguments and results. */
enum RedisScript {
    RESERVE("reserve"),
    REPLACE("replace"),
    CREATE("create"),
    CLAIM("claim"),
    COMPLETE("complete"),
    RECOVER("recover"),
    CANCEL("cancel"),
    REDELIVER("redeliver"),
    FORGET("forget"),
    TAKE_OVER("takeOver"),
    RECOUNT("recount"),
    SAVE_TIME_WHEEL("saveTimeWheel"),
    INDEX("index"),
    PAGE("page");

    private final String title;
    private final String text;
    private final String sha1;

    RedisScript(String title) {
        this.title = title;
        text = read(title + ".lua");
        sha1 = sha1(text);
    }

    /** The name in logs and exceptions. */
    String title() {
        return title;
    }

    String text() {
        return text;
    }

    /** The name by which Redis knows a script that it has loaded. */
    String sha1() {
        return sha1;
    }

    private static String read(String file) {
        try (InputStream in = RedisScript.class.getResourceAsStream(file)) {
            if (in == null) {
                throw new IllegalStateException("missing script: " + file);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String sha1(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-1");
            return HexFormat.of().formatHex(digest.digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // Every JDK has it.
        }
    }
}
