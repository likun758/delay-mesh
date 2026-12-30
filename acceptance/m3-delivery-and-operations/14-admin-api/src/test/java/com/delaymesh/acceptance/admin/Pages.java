// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;

/** Reads all pages of a list. */
final class Pages {
    private Pages() {}

    /** Returns the messages in the order of the list, which has to be the one that is specified. */
    static List<JsonNode> all(Node node, String query) {
        List<JsonNode> found = new ArrayList<>();
        String path = "/messages?" + query;
        JsonNode page = node.get(path);
        while (true) {
            for (JsonNode item : page.get("items")) {
                found.add(item);
            }
            assertEquals(page.get("next_cursor").isNull(), !page.get("has_more").booleanValue());
            if (page.get("next_cursor").isNull()) {
                break;
            }
            page = node.get(path + "&cursor=" + page.get("next_cursor").stringValue());
        }
        for (int i = 1; i < found.size(); i++) {
            assertTrue(isBefore(found.get(i - 1), found.get(i)), "not in the specified order");
        }
        return found;
    }

    private static boolean isBefore(JsonNode first, JsonNode second) {
        int times =
                Long.compare(
                        first.get("deliver_at").longValue(), second.get("deliver_at").longValue());
        return times > 0 || times == 0 && id(first).compareTo(id(second)) > 0;
    }

    static List<String> ids(List<JsonNode> messages) {
        return messages.stream().map(Pages::id).toList();
    }

    private static String id(JsonNode message) {
        return message.get("message_id").stringValue();
    }
}
