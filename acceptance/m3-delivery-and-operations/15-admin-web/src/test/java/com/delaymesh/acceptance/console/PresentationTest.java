// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.deque.html.axecore.playwright.AxeBuilder;
import com.deque.html.axecore.results.Rule;
import com.microsoft.playwright.Page;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** How the data is presented, and to whom. */
class PresentationTest {
    private static final String HTML =
            "<img src=x onerror=\"window.injected=1\"><script>window.injected=1</script>";

    private static Api api(Console console) {
        return new Api(console.page)
                .on(
                        "GET /messages",
                        call ->
                                Api.list(
                                        "two",
                                        List.of(
                                                Api.message("1-1", "failed"),
                                                Api.message("1-2", "pending"))))
                .on(
                        "GET /messages/1-1",
                        call ->
                                Map.of(
                                        "message",
                                        Api.message("1-1", "failed"),
                                        "attempts",
                                        List.of(
                                                Api.attempt(
                                                        1,
                                                        1_798_610_400_123L,
                                                        1_798_610_400_500L,
                                                        "failed",
                                                        "HTTP_500",
                                                        "error"))))
                .on("GET /timewheels", call -> Api.timeWheels(false))
                .on("GET /cluster", call -> Api.cluster(false, "node-a"));
    }

    @Test
    void htmlIsText() {
        try (Site site = new Site("/");
                Console console = new Console(site)) {
            Api api = api(console);
            Map<String, Object> message = Api.message("1-1", "failed");
            message.putAll(Map.of("business_tag", HTML, "last_error", HTML, "sink_type", HTML));
            api.on("GET /messages", call -> Api.list(message))
                    .on(
                            "GET /messages/1-1",
                            call ->
                                    Map.of(
                                            "message",
                                            message,
                                            "attempts",
                                            List.of(Api.attempt(1, 1L, 2L, "failed", HTML, HTML))))
                    .handle(
                            "POST /messages/redeliver",
                            call -> call.error(400, "INVALID_ARGUMENT", HTML));
            console.open("/messages");
            assertThat(console.row("1-1").getByText(HTML).first()).isVisible();
            console.row("1-1").getByTestId("redeliver").click();
            assertThat(console.at("notice")).containsText(HTML);
            console.open("/messages/1-1");
            assertThat(console.at("message-detail").getByText(HTML).first()).isVisible();
            assertThat(console.at("attempt-1")).containsText(HTML);
            console.pause();
            assertEquals(0, console.page.evaluate("() => window.injected"));
            assertEquals(0, console.page.locator("img[src=x]").count());
        }
    }

    /** The ID is any text for the console, although the server only creates simple ones. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "a/b",
                "../cluster",
                "a?b=c#d",
                "100%",
                "汉字 x",
                "<img src=x onerror=\"window.injected=1\">"
            })
    void anIdMayContainAnything(String id) {
        try (Site site = new Site("/");
                Console console = new Console(site)) {
            new Api(console.page).on("GET /messages", call -> Api.list(Api.message(id, "pending")));
            List<Api.Call> calls = new java.util.ArrayList<>();
            console.page.route(
                    url -> url.contains("/admin/v1/messages/"),
                    route -> {
                        calls.add(null);
                        String path = route.request().url();
                        assertEquals(
                                id,
                                java.net.URLDecoder.decode(
                                        path.substring(path.indexOf("/messages/") + 10)
                                                .replace("+", "%2B"),
                                        java.nio.charset.StandardCharsets.UTF_8));
                        route.fulfill(
                                new com.microsoft.playwright.Route.FulfillOptions()
                                        .setContentType("application/json")
                                        .setBody(
                                                Api.JSON.writeValueAsString(
                                                        Map.of(
                                                                "message",
                                                                Api.message(id, "delivered"),
                                                                "attempts",
                                                                List.of()))));
                    });
            console.open("/messages");
            console.page.getByTestId("open").click();
            console.showsStatus(console.at("message-detail").getByTestId("status"), "delivered");
            console.page.reload();
            console.showsStatus(console.at("message-detail").getByTestId("status"), "delivered");
            assertEquals(2, calls.size());
            assertThat(console.page.getByText(id).first()).isVisible();
            assertEquals(0, console.page.evaluate("() => window.injected"));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "zh-CN, Asia/Shanghai, zh, 2026-12-30 14:00:00",
        "zh-TW, UTC, zh, 2026-12-30 06:00:00",
        "en-US, America/New_York, en, 2026-12-30 01:00:00",
        "de-DE, Asia/Kolkata, en, 2026-12-30 11:30:00",
    })
    void followsTheLanguageAndTheTimeZone(String language, String zone, String shown, String time) {
        try (Site site = new Site("/");
                Console console = new Console(site, language, zone)) {
            api(console);
            console.open("/messages");
            Pattern chinese = Pattern.compile("[\u4e00-\u9fff]");
            for (String link : List.of("nav-messages", "nav-timewheels", "filter-search")) {
                if (shown.equals("zh")) {
                    assertThat(console.at(link)).containsText(chinese);
                } else {
                    assertThat(console.at(link)).not().containsText(chinese);
                }
            }
            assertThat(console.page.locator("html"))
                    .hasAttribute("lang", Pattern.compile("^" + shown));
            assertThat(console.row("1-1").getByText(time).first())
                    .hasAttribute("title", "2026-12-30T06:00:00.123Z (1798610400123)");
            console.showsStatus(console.status("1-1"), "failed");
        }
    }

    @Test
    void filtersAndRedeliversWithTheKeyboard() {
        try (Site site = new Site("/");
                Console console = new Console(site)) {
            Api api = api(console);
            api.on("POST /messages/redeliver", call -> Api.results("1-1", null));
            console.open("/messages");
            console.showsRows("1-1", "1-2");
            // From the beginning of the page, with nothing but the keyboard.
            tabTo(console, "filter-status");
            console.choose("filter-status", 4);
            tabTo(console, "filter-search");
            console.page.keyboard().press("Enter");
            console.page.waitForCondition(
                    () -> "failed".equals(api.last("GET /messages").query().get("status")));
            console.pause();
            tabTo(console, "select-1-1");
            console.page.keyboard().press("Space");
            assertThat(console.at("select-1-1")).isChecked();
            tabTo(console, "redeliver-selected");
            console.page.keyboard().press("Enter");
            assertThat(console.at("confirm")).isVisible();
            tabTo(console, "confirm");
            console.page.keyboard().press("Enter");
            console.page.waitForCondition(() -> api.of("POST /messages/redeliver").size() == 1);
            assertThat(console.at("result-1-1")).isVisible();
            assertThat(console.at("confirm")).isHidden();

            // Escape closes a dialog without doing anything.
            tabTo(console, "select-1-1");
            console.page.keyboard().press("Space");
            tabTo(console, "redeliver-selected");
            console.page.keyboard().press("Enter");
            assertThat(console.at("confirm")).isVisible();
            console.page.keyboard().press("Escape");
            assertThat(console.at("confirm")).isHidden();
            assertEquals(1, api.of("POST /messages/redeliver").size());
        }
    }

    private static void tabTo(Console console, String testId) {
        for (int i = 0; i < 80; i++) {
            if (testId.equals(
                    console.page.evaluate(
                            "() => document.activeElement?.closest('[data-testid]')?.dataset.testid"))) {
                return;
            }
            console.page.keyboard().press("Tab");
        }
        throw new AssertionError("The keyboard does not reach " + testId);
    }

    @Test
    void isAccessible() {
        try (Site site = new Site("/");
                Console console = new Console(site)) {
            Api api = api(console);
            console.open("/messages");
            console.showsRows("1-1", "1-2");
            check(console.page, "list");
            console.row("1-2").getByTestId("cancel").click();
            assertThat(console.at("confirm")).isVisible();
            check(console.page, "confirmation");
            console.open("/messages/1-1");
            assertThat(console.at("attempt-1")).isVisible();
            check(console.page, "message");
            console.open("/timewheels");
            assertThat(console.at("timewheel-1")).isVisible();
            check(console.page, "time wheels");
            console.at("shrink").click();
            assertThat(console.at("shrink-node-count")).isVisible();
            check(console.page, "reduction");
            console.open("/cluster");
            assertThat(console.at("controller")).isVisible();
            check(console.page, "cluster");
            api.handle("GET /cluster", call -> call.error(401, "UNAUTHORIZED", "token"));
            console.page.reload();
            assertThat(console.at("token-input")).isVisible();
            check(console.page, "token");
        }
    }

    private static void check(Page page, String name) {
        // Animations change the contrast for a moment.
        page.waitForTimeout(600);
        List<Rule> serious =
                new AxeBuilder(page)
                        .analyze().getViolations().stream()
                                .filter(rule ->
                                        List.of("serious", "critical").contains(rule.getImpact()))
                                .toList();
        assertTrue(
                serious.isEmpty(),
                () ->
                        name
                                + ": "
                                + serious.stream()
                                        .flatMap(rule -> rule.getNodes().stream())
                                        .map(node -> node.getHtml() + node.getFailureSummary())
                                        .toList());
    }
}
