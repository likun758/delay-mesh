// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.microsoft.playwright.Locator;
import com.microsoft.playwright.assertions.LocatorAssertions.IsVisibleOptions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The queries of the message list. */
class ListTest {
    private static final String LIST = "GET /messages";
    // 2026-12-30 14:00:00 in Shanghai
    private static final long TIME = 1_798_610_400_000L;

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
    void withoutFiltersTheServerDecidesAboutTheRange() {
        api.on(LIST, call -> Api.list(Api.message("1-1", "pending")));
        console.open("/messages");
        console.showsRows("1-1");
        assertFalse(api.last(LIST).query().containsKey("from"));
        assertFalse(api.last(LIST).query().containsKey("to"));
        assertFalse(api.last(LIST).query().containsKey("status"));
        assertFalse(api.last(LIST).query().containsKey("cursor"));
        assertThat(console.at("delay-hint")).isVisible();
        assertThat(console.at("range-hint")).isVisible();
    }

    @Test
    void theFiltersAreInTheAddress() {
        api.on(LIST, call -> Api.list());
        console.open("/messages");
        assertThat(console.at("empty")).isVisible();
        console.at("filter-from").fill("2026-12-30 14:00:00");
        console.at("filter-to").fill("2026-12-30 15:00:00");
        console.at("filter-sink-type").fill("kafka");
        console.at("filter-business-tag").fill("a&b=c #1");
        assertEquals(1, api.of(LIST).size(), "a query before the search");
        console.at("filter-business-tag").press("Enter");
        console.page.waitForURL(Pattern.compile("business_tag"));
        console.pause();
        Map<String, String> expected =
                Map.of(
                        "from",
                        "" + TIME,
                        "to",
                        "" + (TIME + 3_600_000),
                        "sink_type",
                        "kafka",
                        "business_tag",
                        "a&b=c #1");
        assertEquals(2, api.of(LIST).size());
        assertTrue(
                api.last(LIST).query().entrySet().containsAll(expected.entrySet()),
                "" + api.last(LIST));
        assertFalse(api.last(LIST).query().containsKey("status"));

        // The address is enough to see the same again, also in the fields.
        String address = console.page.url();
        assertTrue(
                address.contains("from=" + TIME) && address.contains("sink_type=kafka"), address);
        console.page.reload();
        assertThat(console.at("filter-from")).hasValue("2026-12-30 14:00:00");
        assertThat(console.at("filter-business-tag")).hasValue("a&b=c #1");
        console.pause();
        assertEquals(3, api.of(LIST).size());
        assertTrue(
                api.last(LIST).query().entrySet().containsAll(expected.entrySet()),
                "" + api.last(LIST));

        console.page.goBack();
        assertThat(console.at("filter-business-tag")).hasValue("");
        console.pause();
        assertFalse(api.last(LIST).query().containsKey("business_tag"));
    }

    @Test
    void theTimesOfTheAddressKeepTheirMilliseconds() {
        api.on(LIST, call -> Api.list());
        console.open("/messages?from=" + (TIME + 123) + "&to=" + (TIME + 60_456));
        assertThat(console.at("empty")).isVisible();
        console.at("filter-business-tag").fill("x");
        console.at("filter-search").click();
        console.page.waitForURL(Pattern.compile("business_tag"));
        console.pause();
        assertEquals("" + (TIME + 123), api.last(LIST).query().get("from"));
        assertEquals("" + (TIME + 60_456), api.last(LIST).query().get("to"));
    }

    @ParameterizedTest
    @CsvSource({
        "2026-12-30 14:00:00, ''",
        "'', 2026-12-30 14:00:00",
        "2026-12-30 14:00:00, 2026-12-30 14:00:00",
        "2026-12-30 14:00:01, 2026-12-30 14:00:00",
        "2026-12-23 14:00:00, 2026-12-30 14:00:01",
        "2026-12-32 14:00:00, 2026-12-30 14:00:00",
        "yesterday, today",
    })
    void aWrongRangeIsNotSent(String from, String to) {
        api.on(LIST, call -> Api.list());
        console.open("/messages");
        assertThat(console.at("empty")).isVisible();
        console.at("filter-from").fill(from);
        console.at("filter-to").fill(to);
        console.at("filter-search").click();
        assertThat(console.at("filter-error")).isVisible();
        console.pause();
        assertEquals(1, api.of(LIST).size());

        console.at("filter-from").fill("2026-12-23 14:00:00");
        console.at("filter-to").fill("2026-12-30 14:00:00");
        console.at("filter-search").click();
        assertThat(console.at("filter-error")).isHidden();
        console.pause();
        assertEquals(2, api.of(LIST).size());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "from=5&business_tag=x",
                "from=5&to=4&business_tag=x",
                "from=a&to=b&business_tag=x",
                "from=1&to=604800002&business_tag=x",
                "status=unknown&business_tag=x",
                "limit=1000&business_tag=x",
                "limit=0&business_tag=x",
            })
    void wrongParametersOfTheAddressAreIgnored(String parameters) {
        api.on(LIST, call -> Api.list());
        console.open("/messages?" + parameters);
        assertThat(console.at("empty")).isVisible();
        Map<String, String> query = api.last(LIST).query();
        assertEquals("x", query.get("business_tag"));
        assertFalse(
                query.containsKey("from") || query.containsKey("to") || query.containsKey("status"),
                "" + query);
        assertTrue(List.of("20").contains(query.getOrDefault("limit", "20")), "" + query);
    }

    @Test
    void turnsThePagesWithTheSameFilters() {
        api.on(
                LIST,
                call ->
                        switch (call.query().getOrDefault("cursor", "")) {
                            case "" -> Api.list("two", List.of(Api.message("1-1", "failed")));
                            case "two" -> Api.list("three", List.of(Api.message("1-2", "failed")));
                            default -> Api.list(Api.message("1-3", "failed"));
                        });
        console.open("/messages?business_tag=x&limit=50");
        console.showsRows("1-1");
        assertThat(console.at("page-previous")).isDisabled();
        console.at("page-next").click();
        console.showsRows("1-2");
        console.at("page-next").click();
        console.showsRows("1-3");
        assertThat(console.at("page-next")).isDisabled();
        assertEquals("three", api.last(LIST).query().get("cursor"));
        assertEquals("x", api.last(LIST).query().get("business_tag"));
        assertEquals("50", api.last(LIST).query().get("limit"));
        assertFalse(console.page.url().contains("cursor"), console.page.url());
        console.at("page-previous").click();
        console.showsRows("1-2");
        console.at("page-previous").click();
        console.showsRows("1-1");
        assertFalse(api.last(LIST).query().containsKey("cursor"));

        // Another filter begins with the first page.
        console.at("page-next").click();
        console.showsRows("1-2");
        console.at("filter-business-tag").fill("y");
        console.at("filter-search").click();
        console.showsRows("1-1");
        assertEquals("y", api.last(LIST).query().get("business_tag"));
        assertFalse(api.last(LIST).query().containsKey("cursor"));
        assertThat(console.at("page-previous")).isDisabled();

        // So does the same filter once more.
        console.at("page-next").click();
        console.showsRows("1-2");
        console.at("filter-search").click();
        console.showsRows("1-1");
        assertFalse(api.last(LIST).query().containsKey("cursor"));
    }

    @Test
    void anInvalidCursorLeadsToTheFirstPage() {
        api.handle(
                LIST,
                call -> {
                    if (call.query().containsKey("cursor")) {
                        call.error(400, "INVALID_CURSOR", "wrong");
                    } else {
                        call.ok(Api.list("old", List.of(Api.message("1-1", "failed"))));
                    }
                });
        console.open("/messages");
        console.showsRows("1-1");
        console.at("page-next").click();
        console.pause();
        console.showsRows("1-1");
        assertEquals(3, api.of(LIST).size());
        assertThat(console.at("page-previous")).isDisabled();
        assertThat(console.at("error")).isHidden();
    }

    @Test
    void returnsFromAMessageToTheSamePage() {
        api.on(
                LIST,
                call ->
                        call.query().containsKey("cursor")
                                ? Api.list(Api.message("1-2", "failed"))
                                : Api.list("two", List.of(Api.message("1-1", "failed"))));
        api.on(
                "GET /messages/1-2",
                call -> Map.of("message", Api.message("1-2", "failed"), "attempts", List.of()));
        console.open("/messages?business_tag=x");
        console.at("page-next").click();
        console.showsRows("1-2");
        console.row("1-2").getByTestId("open").click();
        assertThat(console.at("message-detail")).isVisible();
        int before = api.of(LIST).size();
        console.page.goBack();
        console.showsRows("1-2");
        console.pause();
        assertEquals(before + 1, api.of(LIST).size());
        assertEquals("two", api.last(LIST).query().get("cursor"));
        assertThat(console.at("page-previous")).isEnabled();
    }

    @Test
    void anEmptyPageIsNotTheEnd() {
        api.on(
                LIST,
                call ->
                        call.query().containsKey("cursor")
                                ? Api.list()
                                : Api.list("two", List.of()));
        console.open("/messages?status=failed");
        assertThat(console.at("continue-hint")).isVisible();
        assertThat(console.at("empty")).isHidden();
        // Failed messages are listed without delay.
        assertThat(console.at("delay-hint")).isHidden();
        console.at("page-next").click();
        assertThat(console.at("empty")).isVisible();
        assertThat(console.at("continue-hint")).isHidden();
    }

    @Test
    void aStorageWithoutQueriesIsNotEmpty() {
        api.handle(
                LIST,
                call ->
                        call.answer(
                                200,
                                Api.list(),
                                Map.of("X-DelayMesh-Unsupported", "message-queries")));
        console.open("/messages");
        assertThat(console.at("unsupported")).isVisible();
        assertThat(console.at("empty")).isHidden();
    }

    /** Check 4: whatever answers last, the last query is shown. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aLateAnswerDoesNotReplaceANewerOne(boolean failure) {
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(LIST, waiting::add);
        List<String> cancelled = new ArrayList<>();
        console.page.onRequestFailed(request -> cancelled.add(request.url()));
        console.open("/messages?business_tag=first");
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.at("filter-business-tag").fill("second");
        console.at("filter-search").click();
        console.page.waitForCondition(() -> waiting.size() == 2);
        // The first query is cancelled, because the server only runs a few, and is no failure.
        console.pause();
        assertEquals(1, cancelled.size());
        assertTrue(cancelled.getFirst().contains("first"), cancelled::toString);
        assertThat(console.at("error")).isHidden();
        waiting.get(1).ok(Api.list(Api.message("2-2", "pending")));
        console.showsRows("2-2");
        late(waiting.get(0), failure);
        console.pause();
        console.showsRows("2-2");
        assertThat(console.at("error")).isHidden();
        assertThat(console.at("filter-business-tag")).hasValue("second");
    }

    @Test
    void aLateAnswerDoesNotReplaceANewerPage() {
        List<Api.Call> waiting = new ArrayList<>();
        api.on(LIST, call -> Api.list("two", List.of(Api.message("1-1", "pending"))));
        console.open("/messages");
        console.showsRows("1-1");
        api.handle(LIST, waiting::add);
        console.at("page-next").click();
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.at("filter-search").click();
        console.page.waitForCondition(() -> waiting.size() == 2);
        waiting.get(1).ok(Api.list("two", List.of(Api.message("1-1", "delivering"))));
        console.showsStatus(console.status("1-1"), "delivering");
        late(waiting.get(0), false);
        console.pause();
        console.showsRows("1-1");
        assertThat(console.at("page-previous")).isDisabled();
    }

    /** The browser has usually cancelled the request, so nobody may receive the answer. */
    private static void late(Api.Call call, boolean failure) {
        if (failure) {
            call.error(503, "STORAGE_UNAVAILABLE", "late");
        } else {
            call.ok(Api.list(Api.message("9-9", "pending")));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "/messages, GET /messages, message-1-1",
        "/messages/1-1, GET /messages/1-1, message-detail",
        "/timewheels, GET /timewheels, timewheel-1",
        "/cluster, GET /cluster, controller"
    })
    void aFailedQueryKeepsTheDataAndCanBeRepeated(String page, String request, String shown) {
        console.page.clock().install();
        Map<String, Object> message = Api.message("1-1", "delivered");
        Object good =
                switch (page) {
                    case "/messages" -> Api.list("two", List.of(message));
                    case "/timewheels" -> Api.timeWheels(true);
                    case "/cluster" -> Api.cluster(true, "node-a");
                    default -> Map.of("message", message, "attempts", List.of());
                };
        // The first one, without older data.
        api.handle(request, Api.Call::badGateway);
        console.open(page);
        assertThat(console.at("error")).containsText("502");
        api.on(request, call -> good);
        console.at("retry").click();
        assertThat(console.at(shown)).isVisible();
        assertThat(console.at("error")).isHidden();
        if (page.startsWith("/messages/")) {
            return; // Nothing on this page repeats its query.
        }
        for (Consumer<Api.Call> failure :
                List.<Consumer<Api.Call>>of(
                        call -> call.error(503, "STORAGE_UNAVAILABLE", "no Redis"),
                        Api.Call::lose)) {
            api.handle(request, failure);
            if (page.equals("/messages")) {
                console.at("filter-search").click();
            } else {
                console.control("auto-refresh", "switch").press("Space");
                console.page.clock().runFor(10_000);
            }
            assertThat(console.at("error")).isVisible();
            assertThat(console.at(shown)).isVisible();
            if (!page.equals("/messages")) {
                console.control("auto-refresh", "switch").press("Space");
            }
            api.on(request, call -> good);
            console.at("retry").click();
            assertThat(console.at("error")).isHidden();
            assertThat(console.at(shown)).isVisible();
        }
    }

    /** They do not match what the page says about them. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theMessagesOfOldFiltersDisappear(boolean failure) {
        api.on(LIST, call -> Api.list(Api.message("1-1", "pending")));
        console.open("/messages");
        console.showsRows("1-1");
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(LIST, waiting::add);
        console.at("filter-business-tag").fill("x");
        console.at("filter-search").click();
        console.page.waitForCondition(() -> waiting.size() == 1);
        if (failure) {
            waiting.getFirst().error(503, "STORAGE_UNAVAILABLE", "no Redis");
            assertThat(console.at("error")).isVisible();
        }
        console.showsRows();
        assertThat(console.at("empty")).isHidden();
    }

    /** Neither two clicks nor a failure may lose the way back. */
    @Test
    void eachPageIsTurnedOnce() {
        Consumer<Api.Call> pages =
                call -> {
                    String cursor = call.query().getOrDefault("cursor", "1");
                    int page = Integer.parseInt(cursor);
                    call.ok(
                            Api.list(
                                    "" + (page + 1), List.of(Api.message(page + "-1", "pending"))));
                };
        api.handle(LIST, pages);
        console.open("/messages");
        console.showsRows("1-1");
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(LIST, waiting::add);
        console.at("page-next").dblclick(new Locator.DblclickOptions().setForce(true));
        console.page.waitForCondition(() -> !waiting.isEmpty());
        console.pause();
        assertEquals(1, waiting.size());
        api.handle(LIST, pages);
        pages.accept(waiting.getFirst());
        console.showsRows("2-1");
        console.at("page-previous").click();
        console.showsRows("1-1");

        api.handle(LIST, call -> call.error(503, "STORAGE_UNAVAILABLE", "no Redis"));
        console.at("page-next").click();
        assertThat(console.at("error")).isVisible();
        api.handle(LIST, pages);
        console.at("page-next").click();
        console.showsRows("2-1");
        console.at("page-previous").click();
        console.showsRows("1-1");
        assertThat(console.at("page-previous")).isDisabled();
    }

    @Test
    void anotherErrorIsShownWithItsCodeAndRequest() {
        api.handle(LIST, call -> call.error(500, "INTERNAL_ERROR", "something broke"));
        console.open("/messages");
        assertThat(console.at("error")).containsText("something broke");
        assertThat(console.at("error")).containsText("INTERNAL_ERROR");
        assertThat(console.at("error")).containsText("request-7");
    }

    @Test
    void aQueryThatIsNotAnsweredEndsAfter15Seconds() {
        api.handle(LIST, call -> {});
        console.open("/messages");
        console.page.waitForCondition(() -> api.calls.size() == 1);
        assertThat(console.at("error")).isVisible(new IsVisibleOptions().setTimeout(20_000));
    }

    @Test
    void leavesForTheListFromUnknownPaths() {
        api.on(LIST, call -> Api.list());
        console.open("/nowhere/at/all");
        assertThat(console.at("empty")).isVisible();
        assertTrue(console.page.url().endsWith("#/messages"), console.page.url());
    }
}
