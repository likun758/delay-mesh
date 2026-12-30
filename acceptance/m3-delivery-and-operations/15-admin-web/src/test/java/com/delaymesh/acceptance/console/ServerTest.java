// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.microsoft.playwright.Locator;
import com.microsoft.playwright.assertions.LocatorAssertions.IsVisibleOptions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 2: the usual work of an administrator, with a real node. */
class ServerTest {
    private static final String TOKEN = "admin-token-0123456789";
    private static final String[] AUTHORIZED = {"Authorization", "Bearer " + TOKEN};

    /** Behind the same origin, and from another one. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(300)
    void anAdministratorFindsAndRepairsMessages(boolean sameOrigin) {
        try (Site site = new Site("/console/");
                Receiver receiver = new Receiver();
                Node node =
                        new Node(Node.cluster(), "node-1")
                                .with("DELAYMESH_ADMIN_TOKENS", TOKEN)
                                .with("DELAYMESH_ADMIN_CORS_ORIGINS", site.origin())
                                .start()
                                .ready()) {
            if (sameOrigin) {
                site.api(node.managementUri("/"));
            } else {
                String api = node.managementUri("").toString();
                site.config("window.DELAYMESH_CONFIG = { apiBaseUrl: \"" + api + "\" };")
                        .connect(api);
            }
            String waiting = node.send(3_600, receiver.config("/ok"));
            List<String> failed = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                failed.add(node.send(1, receiver.config("/reject")));
            }
            for (int i = 0; i < 25; i++) {
                node.send(7_200, receiver.config("/ok"));
            }
            for (String id : failed) {
                Waiting.until(30, () -> node.status(id).equals("failed"));
            }
            Waiting.until(
                    30,
                    () ->
                            node.admin("GET", "/messages?limit=100", null, AUTHORIZED)
                                            .body()
                                            .get("items")
                                            .size()
                                    == 29);

            try (Console console = new Console(site)) {
                console.open("/messages");
                console.at("token-input").fill(TOKEN);
                console.at("token-submit").click();
                Locator rows = console.page.locator("[data-testid^=message-]");
                assertThat(rows).hasCount(20);
                Set<String> seen = new HashSet<>(ids(rows));
                console.at("page-next").click();
                assertThat(rows).hasCount(9);
                seen.addAll(ids(rows));
                assertEquals(29, seen.size());

                console.row(waiting).getByTestId("cancel").click();
                console.at("confirm").click();
                console.showsStatus(console.status(waiting), "cancelled");
                assertEquals("cancelled", node.status(waiting));

                console.choose("filter-status", 4);
                console.at("filter-search").click();
                console.showsRows(failed.toArray(String[]::new));
                console.row(failed.getFirst()).getByTestId("open").click();
                assertThat(console.at("attempt-1")).containsText("400");
                receiver.accepting = true;
                console.at("message-detail").getByTestId("redeliver").click();
                Waiting.until(20, () -> node.status(failed.getFirst()).equals("delivered"));
                console.page.reload();
                console.showsStatus(
                        console.at("message-detail").getByTestId("status"), "delivered");
                assertThat(console.at("attempt-2")).isVisible();

                console.page.goBack();
                console.showsRows(failed.get(1), failed.get(2));
                console.at("select-" + failed.get(1)).check();
                console.at("select-" + failed.get(2)).check();
                console.at("redeliver-selected").click();
                console.at("confirm").click();
                assertThat(console.at("result-" + failed.get(1))).isVisible();
                assertThat(console.at("result-" + failed.get(2))).isVisible();
                assertThat(console.at("empty")).isVisible();
                for (String id : failed) {
                    Waiting.until(20, () -> node.status(id).equals("delivered"));
                }

                console.at("open-message-id").fill("1-1");
                console.at("open-message-id").press("Enter");
                assertThat(console.at("not-found")).isVisible();
            }
        }
    }

    private static List<String> ids(Locator rows) {
        return rows.all().stream().map(row -> row.getAttribute("data-testid")).toList();
    }

    @Test
    @Timeout(400)
    void theTimeWheelsOfALostNodeAreTakenAway() {
        String cluster = Node.cluster();
        try (Site site = new Site("/");
                Node a = new Node(cluster, "node-a").start().ready();
                Node b = new Node(cluster, "node-b").start().ready();
                Console console = new Console(site.api(a.managementUri("/")))) {
            Waiting.until(200, () -> a.get("/timewheels").get("items").size() == 8);
            console.open("/cluster");
            assertThat(console.at("controller")).hasText("node-a");
            console.showsStatus(console.at("node-node-b").getByTestId("status"), "ready");
            b.stop();
            Waiting.until(60, () -> a.get("/cluster").get("nodes").size() == 1);

            console.at("nav-timewheels").click();
            console.at("shrink").click();
            assertThat(console.at("shrink-ready-count")).hasText("1");
            console.at("shrink-node-count").fill("2");
            console.at("confirm").click();
            console.pause();
            assertThat(console.at("confirm")).isVisible();
            console.at("shrink-node-count").fill("1");
            console.at("confirm").click();
            assertThat(console.at("notice")).isVisible(new IsVisibleOptions().setTimeout(20_000));
            assertThat(console.at("confirm")).isHidden();
            long retired =
                    a.get("/timewheels")
                                    .get("items")
                                    .valueStream()
                                    .filter(wheel ->
                                            !"active".equals(Node.text(wheel, "lifecycle")))
                                    .count()
                            + 8
                            - a.get("/timewheels").get("items").size();
            assertTrue(retired > 0, "nothing retires");
        }
    }
}
