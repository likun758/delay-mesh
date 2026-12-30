// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.microsoft.playwright.Locator;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The pages of the time wheels and of the cluster. */
class ClusterTest {
    private static final String WHEELS = "GET /timewheels";
    private static final String CLUSTER = "GET /cluster";
    private static final String SHRINK = "POST /timewheels/shrink";

    private final Site site = new Site("/");
    private final Console console = new Console(site);
    private final Api api = new Api(console.page);

    @AfterEach
    void close() {
        try (site) {
            console.close();
        }
    }

    @Test
    void showsTimeWheelsAndNodes() {
        api.on(WHEELS, call -> Api.timeWheels(true))
                .on(CLUSTER, call -> Api.cluster(true, "node-a"));
        console.open("/timewheels");
        assertThat(console.at("timewheel-1")).containsText("node-a");
        assertThat(console.at("timewheel-1")).containsText("node-b");
        assertThat(console.at("timewheel-1").getByTestId("pending")).hasText("12");
        assertThat(console.at("timewheel-1").getByTestId("inflight")).hasText("0");
        // What could not be read is not zero.
        assertThat(console.at("timewheel-2").getByTestId("pending")).hasText("—");
        assertThat(console.at("timewheel-2").getByTestId("inflight")).hasText("—");
        console.showsStatus(console.at("timewheel-2").getByTestId("status"), "switching");
        console.showsStatus(console.at("timewheel-2").getByTestId("lifecycle"), "retiring");
        assertThat(console.at("stale")).isHidden();

        console.at("nav-cluster").click();
        assertThat(console.at("controller")).hasText("node-a");
        console.showsStatus(console.at("node-node-c").getByTestId("status"), "not_ready");
        assertThat(console.at("node-node-a")).containsText("10.0.0.1");
        assertThat(console.at("node-node-a")).containsText("4");
        assertThat(console.at("node-node-a")).containsText("3");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/timewheels", "/cluster"})
    void oldDataIsMarked(String page) {
        api.on(WHEELS, call -> Api.timeWheels(false)).on(CLUSTER, call -> Api.cluster(false, null));
        console.open(page);
        assertThat(console.at("stale")).containsText("2026-12-30 14:00:00");
    }

    @ParameterizedTest
    @CsvSource({"/timewheels, GET /timewheels", "/cluster, GET /cluster"})
    void refreshesOnlyWhenSwitchedOnAndVisible(String page, String request) {
        api.on(WHEELS, call -> Api.timeWheels(true))
                .on(CLUSTER, call -> Api.cluster(true, "node-a"))
                .on("GET /messages", call -> Api.list());
        console.page.clock().install();
        console.page.addInitScript(
                "window.away = false; Object.defineProperty(document, 'hidden', {get: () => window.away});"
                        + "Object.defineProperty(document, 'visibilityState', {get: () => window.away ? 'hidden' : 'visible'});");
        console.open(page);
        assertThat(console.control("auto-refresh", "switch")).hasAttribute("aria-checked", "false");
        console.page.clock().runFor(35_000);
        assertEquals(1, api.of(request).size());
        visible(false);
        visible(true);
        console.pause();
        assertEquals(1, api.of(request).size());

        console.control("auto-refresh", "switch").press("Space");
        assertThat(console.control("auto-refresh", "switch")).hasAttribute("aria-checked", "true");
        int before = api.of(request).size();
        for (int i = 1; i <= 3; i++) {
            console.page.clock().runFor(10_000);
            int expected = before + i;
            console.page.waitForCondition(() -> api.of(request).size() == expected);
            console.pause();
        }

        // Not while the previous one is not answered.
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(request, waiting::add);
        console.page.clock().runFor(10_000);
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.page.clock().runFor(10_000);
        console.pause();
        assertEquals(1, waiting.size());
        api.on(WHEELS, call -> Api.timeWheels(true))
                .on(CLUSTER, call -> Api.cluster(true, "node-a"));
        waiting.getFirst()
                .ok(request.equals(WHEELS) ? Api.timeWheels(true) : Api.cluster(true, "node-a"));
        console.pause();

        visible(false);
        int hidden = api.of(request).size();
        console.page.clock().runFor(60_000);
        console.pause();
        assertEquals(hidden, api.of(request).size());
        visible(true);
        console.pause();
        assertEquals(hidden + 1, api.of(request).size());

        console.at("nav-messages").click();
        assertThat(console.at("empty")).isVisible();
        int left = api.of(request).size();
        console.page.clock().runFor(30_000);
        console.pause();
        assertEquals(left, api.of(request).size());
        // The switch is not remembered.
        console.page.goBack();
        assertThat(console.control("auto-refresh", "switch")).hasAttribute("aria-checked", "false");
    }

    private void visible(boolean visible) {
        console.page.evaluate(
                "away => { window.away = away; document.dispatchEvent(new Event('visibilitychange')); }",
                !visible);
    }

    private void openDialog() {
        api.on(WHEELS, call -> Api.timeWheels(true))
                .on(CLUSTER, call -> Api.cluster(true, "node-a"));
        console.open("/timewheels");
        console.at("shrink").click();
        assertThat(console.at("shrink-ready-count")).hasText("2");
    }

    @Test
    void theAdministratorEntersTheNumberOfNodes() {
        openDialog();
        assertThat(console.at("shrink-node-count")).hasValue("");
        console.pause();
        assertThat(console.at("confirm")).not().isFocused();
        api.on(SHRINK, call -> Map.of("tw_ids", List.of("7", "9")));
        for (String wrong : List.of("", "0", "-1", "1.5", "two")) {
            console.at("shrink-node-count").fill(wrong);
            console.at("confirm").click();
            console.pause();
            assertEquals(0, api.of(SHRINK).size(), wrong);
            assertThat(console.at("shrink-error")).isVisible();
        }
        int before = api.of(WHEELS).size();
        console.at("shrink-node-count").fill("2");
        console.at("confirm").click();
        console.notices("done");
        assertThat(console.at("notice")).containsText("7");
        assertThat(console.at("notice")).containsText("9");
        assertThat(console.at("confirm")).isHidden();
        assertEquals(2, api.last(SHRINK).body().get("node_count").intValue());
        console.page.waitForCondition(() -> api.of(WHEELS).size() == before + 1);

        // The next time, the number has to be entered again.
        api.on(SHRINK, call -> Map.of("tw_ids", List.of()));
        console.at("shrink").click();
        assertThat(console.at("shrink-node-count")).hasValue("");
        console.at("shrink-node-count").fill("2");
        console.at("confirm").click();
        console.notices("nothing-to-shrink");
    }

    @Test
    void anotherNumberOfNodesIsExplained() {
        openDialog();
        api.handle(SHRINK, call -> call.error(409, "NODE_COUNT_MISMATCH", "3 nodes are ready"));
        int before = api.of(CLUSTER).size();
        console.at("shrink-node-count").fill("2");
        console.at("confirm").click();
        assertThat(console.at("shrink-error")).containsText("3 nodes are ready");
        assertThat(console.at("confirm")).isVisible();
        console.page.waitForCondition(() -> api.of(CLUSTER).size() == before + 1);
        console.pause();
        assertThat(console.at("confirm")).isVisible();
        assertEquals(1, api.of(SHRINK).size());
    }

    @Test
    void aReductionWithoutATokenIsNotExecuted() {
        openDialog();
        api.handle(SHRINK, call -> call.error(401, "UNAUTHORIZED", "token"));
        console.at("shrink-node-count").fill("2");
        console.at("confirm").click();
        assertThat(console.at("token-input")).isVisible();
        console.notices("not-executed");
    }

    @Test
    void anUnknownResultOfTheReductionIsNotAFailure() {
        openDialog();
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(SHRINK, waiting::add);
        int before = api.of(WHEELS).size();
        console.at("shrink-node-count").fill("2");
        console.at("confirm").dblclick(new Locator.DblclickOptions().setForce(true));
        console.page.waitForCondition(() -> !waiting.isEmpty());
        console.pause();
        assertEquals(1, waiting.size());
        waiting.getFirst().lose();
        console.noticesThatTheResultIsUnknown();
        console.page.waitForCondition(() -> api.of(WHEELS).size() == before + 1);
        console.pause();
        assertEquals(1, api.of(SHRINK).size());
    }
}
