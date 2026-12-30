// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.microsoft.playwright.Locator;
import com.microsoft.playwright.Mouse;
import com.microsoft.playwright.assertions.LocatorAssertions.IsVisibleOptions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Cancels and redelivers messages. */
class ActionTest {
    private static final String LIST = "GET /messages";
    private static final String CANCEL = "DELETE /messages/1-1";
    private static final String REDELIVER = "POST /messages/redeliver";

    private final Site site = new Site("/");
    private final Console console = new Console(site);
    private final Api api = new Api(console.page);

    @AfterEach
    void close() {
        try (site) {
            console.close();
        }
    }

    private void detail(String id, String status, Map<?, ?>... attempts) {
        api.on(
                "GET /messages/" + id,
                call -> Map.of("message", Api.message(id, status), "attempts", List.of(attempts)));
    }

    private static Set<String> ids(Api.Call call) {
        Set<String> ids = new HashSet<>();
        call.body().get("message_ids").forEach(id -> ids.add(id.stringValue()));
        return ids;
    }

    @ParameterizedTest
    @CsvSource({
        "pending, 1, 0",
        "delivering, 0, 0",
        "delivered, 0, 0",
        "failed, 0, 1",
        "cancelled, 0, 0"
    })
    void theStatusDecidesWhatIsPossible(String status, int cancel, int redeliver) {
        api.on(LIST, call -> Api.list(Api.message("1-1", status)));
        detail("1-1", status);
        console.open("/messages");
        console.showsStatus(console.status("1-1"), status);
        assertThat(console.row("1-1").getByTestId("cancel"))
                .isVisible(new IsVisibleOptions().setVisible(cancel == 1));
        assertThat(console.row("1-1").getByTestId("redeliver"))
                .isVisible(new IsVisibleOptions().setVisible(redeliver == 1));
        if (redeliver == 1) {
            assertThat(console.at("select-1-1")).isEnabled();
        } else {
            assertThat(console.at("select-1-1")).isDisabled();
        }
        console.row("1-1").getByTestId("open").click();
        Locator detail = console.at("message-detail");
        console.showsStatus(detail.getByTestId("status"), status);
        assertThat(detail.getByTestId("cancel"))
                .isVisible(new IsVisibleOptions().setVisible(cancel == 1));
        assertThat(detail.getByTestId("redeliver"))
                .isVisible(new IsVisibleOptions().setVisible(redeliver == 1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void cancelsAfterAConfirmation(boolean list) {
        api.on(
                LIST,
                call -> Api.list(Api.message("1-1", "pending"), Api.message("1-2", "pending")));
        detail("1-1", "pending");
        api.on(
                CANCEL,
                call -> {
                    api.on(
                            LIST,
                            any ->
                                    Api.list(
                                            Api.message("1-1", "cancelled"),
                                            Api.message("1-2", "pending")));
                    detail("1-1", "cancelled");
                    return Map.of("message_id", "1-1", "status", "cancelled");
                });
        console.open(list ? "/messages" : "/messages/1-1");
        Locator place = list ? console.row("1-1") : console.at("message-detail");
        place.getByTestId("cancel").click();
        assertThat(console.at("confirm")).isVisible();
        console.pause();
        assertThat(console.at("confirm")).not().isFocused();
        console.at("confirm-cancel").click();
        assertThat(console.at("confirm")).isHidden();
        console.pause();
        assertEquals(0, api.of(CANCEL).size());

        place.getByTestId("cancel").click();
        console.at("confirm").click();
        console.showsStatus(place.getByTestId("status"), "cancelled");
        console.notices("done");
        assertThat(console.at("notice")).containsText("1-1");
        assertThat(console.at("confirm")).isHidden();
        assertEquals(1, api.of(CANCEL).size());
    }

    @Test
    void aDoubleClickSendsOneRequest() {
        api.on(LIST, call -> Api.list(Api.message("1-1", "failed"), Api.message("1-2", "pending")));
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(REDELIVER, waiting::add);
        api.handle("DELETE /messages/1-2", waiting::add);
        console.open("/messages");
        console.row("1-1").getByTestId("redeliver").dblclick();
        console.page.waitForCondition(() -> !waiting.isEmpty());
        assertThat(console.row("1-1").getByTestId("redeliver")).isDisabled();
        console.pause();
        assertEquals(1, waiting.size());
        waiting.getFirst().ok(Api.results("1-1", null));
        assertThat(console.row("1-1").getByTestId("redeliver")).isEnabled();

        waiting.clear();
        console.row("1-2").getByTestId("cancel").click();
        console.at("confirm").dblclick(new Locator.DblclickOptions().setForce(true));
        console.page.waitForCondition(() -> !waiting.isEmpty());
        console.pause();
        assertEquals(1, waiting.size());
        waiting.getFirst().ok(Map.of("message_id", "1-2", "status", "cancelled"));
        assertThat(console.at("confirm")).isHidden();
    }

    /** Until the list has been read again, it shows what was before. */
    @Test
    void nothingIsStartedFromOldRows() {
        api.on(LIST, call -> Api.list("two", List.of(Api.message("1-1", "failed"))));
        api.on(REDELIVER, call -> Api.results("1-1", null));
        console.open("/messages");
        console.at("select-1-1").check();
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(LIST, waiting::add);
        console.row("1-1").getByTestId("redeliver").click();
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.notices("done");
        assertThat(console.row("1-1").getByTestId("redeliver")).isDisabled();
        waiting.getFirst().ok(Api.list("two", List.of(Api.message("1-1", "failed"))));
        assertThat(console.row("1-1").getByTestId("redeliver")).isEnabled();

        console.at("select-1-1").check();
        console.at("page-next").click();
        console.page.waitForCondition(() -> waiting.size() == 2);
        assertThat(console.at("redeliver-selected")).isDisabled();
        Locator select = console.at("select-1-1");
        if (select.isVisible() && select.isEnabled()) {
            select.setChecked(false);
            select.setChecked(true);
        }
        waiting.getLast().ok(Api.list(Api.message("1-2", "failed")));
        console.showsRows("1-2");
        assertThat(console.at("redeliver-selected")).isDisabled();
        assertEquals(1, api.of(REDELIVER).size());
    }

    /** The notice can move the rows, so that the second click meets another message. */
    @Test
    void theSecondClickOfADoubleClickMeetsNothing() {
        api.on(
                LIST,
                call ->
                        Api.list(
                                Api.message("1-1", "failed"),
                                Api.message("1-2", "failed"),
                                Api.message("1-3", "failed"),
                                Api.message("1-4", "failed")));
        api.handle(REDELIVER, call -> call.ok(Api.results(ids(call).iterator().next(), null)));
        console.open("/messages");
        console.row("1-3").getByTestId("redeliver").click();
        console.notices("done");
        assertThat(console.row("1-2").getByTestId("redeliver")).isEnabled();
        var button = console.row("1-2").getByTestId("redeliver").boundingBox();
        console.page.mouse().move(button.x + button.width / 2, button.y + button.height / 2);
        console.page.mouse().down(new Mouse.DownOptions().setClickCount(2));
        console.page.mouse().up(new Mouse.UpOptions().setClickCount(2));
        console.pause();
        assertEquals(1, api.of(REDELIVER).size());
        assertEquals(Set.of("1-3"), ids(api.last(REDELIVER)));
    }

    @Test
    void redeliversTheSelectedMessages() {
        List<Map<String, Object>> before =
                List.of(
                        Api.message("1-1", "failed"),
                        Api.message("1-2", "failed"),
                        Api.message("1-3", "failed"),
                        Api.message("1-4", "failed"),
                        Api.message("1-5", "failed"),
                        Api.message("1-6", "delivered"),
                        Api.message("1-7", "failed"),
                        Api.message("1-8", "failed"),
                        Api.message("1-9", "failed"));
        api.on(LIST, call -> Api.list("two", before));
        api.on(
                REDELIVER,
                call -> {
                    api.on(
                            LIST,
                            any ->
                                    Api.list(
                                            "two",
                                            List.of(
                                                    Api.message("1-1", "pending"),
                                                    Api.message("1-2", "failed"),
                                                    Api.message("1-3", "delivered"),
                                                    Api.message("1-5", "failed"),
                                                    Api.message("1-6", "delivered"))));
                    return Api.results(
                            "1-1",
                            null,
                            "1-2",
                            "STORAGE_UNAVAILABLE",
                            "1-3",
                            "MESSAGE_STATE_CONFLICT",
                            "1-4",
                            "MESSAGE_NOT_FOUND",
                            "1-7",
                            "LEADER_UNAVAILABLE",
                            "1-8",
                            "INTERNAL_ERROR",
                            "1-9",
                            "CAPACITY_EXCEEDED");
                });
        Set<String> chosen = Set.of("1-1", "1-2", "1-3", "1-4", "1-7", "1-8", "1-9");
        console.open("/messages");
        assertThat(console.at("redeliver-selected")).isDisabled();
        for (String id : chosen) {
            console.at("select-" + id).check();
        }
        console.at("redeliver-selected").click();
        console.pause();
        assertEquals(0, api.of(REDELIVER).size());
        console.at("confirm").click();
        console.showsStatus(console.status("1-1"), "pending");
        assertEquals(chosen, ids(api.last(REDELIVER)));

        assertThat(console.page.locator("[data-testid^=result-]")).hasCount(7);
        console.notices("done");
        console.showsStatus(console.at("result-1-1"), "done");
        console.showsStatus(console.at("result-1-2"), "unknown");
        console.showsStatus(console.at("result-1-3"), "conflict");
        console.showsStatus(console.at("result-1-4"), "not-found");
        console.showsStatus(console.at("result-1-7"), "not-executed");
        console.showsStatus(console.at("result-1-8"), "unknown");
        console.showsStatus(console.at("result-1-9"), "error");
        assertThat(console.at("select-1-1")).not().isChecked();
        assertThat(console.at("select-1-2")).isChecked();
        assertThat(console.at("select-1-3")).not().isChecked();
        assertThat(console.at("select-1-5")).not().isChecked();

        // Only what is still selected is sent the next time.
        api.on(REDELIVER, call -> Api.results("1-2", null));
        console.at("redeliver-selected").click();
        console.at("confirm").click();
        console.page.waitForCondition(() -> api.of(REDELIVER).size() == 2);
        assertEquals(Set.of("1-2"), ids(api.last(REDELIVER)));
    }

    @Test
    void theSelectionEndsWithThePage() {
        api.on(
                LIST,
                call ->
                        call.query().containsKey("cursor")
                                ? Api.list(Api.message("1-2", "failed"))
                                : Api.list("two", List.of(Api.message("1-1", "failed"))));
        api.on(REDELIVER, call -> Api.results("1-2", null));
        console.open("/messages");
        console.at("select-1-1").check();
        console.at("page-next").click();
        console.showsRows("1-2");
        assertThat(console.at("redeliver-selected")).isDisabled();
        console.at("select-1-2").check();
        console.at("redeliver-selected").click();
        console.at("confirm").click();
        console.page.waitForCondition(() -> api.of(REDELIVER).size() == 1);
        assertEquals(Set.of("1-2"), ids(api.last(REDELIVER)));
        // The same page is shown again.
        console.pause();
        assertEquals("two", api.last(LIST).query().get("cursor"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aConflictShowsThePresentState(boolean cancel) {
        String status = cancel ? "pending" : "failed";
        api.on(LIST, call -> Api.list(Api.message("1-1", status)));
        Consumer<Api.Call> conflict =
                call -> {
                    api.on(LIST, any -> Api.list(Api.message("1-1", "delivering")));
                    if (cancel) {
                        call.error(409, "MESSAGE_STATE_CONFLICT", "wrong state");
                    } else {
                        call.ok(Api.results("1-1", "MESSAGE_STATE_CONFLICT"));
                    }
                };
        api.handle(CANCEL, conflict).handle(REDELIVER, conflict);
        console.open("/messages");
        console.row("1-1").getByTestId(cancel ? "cancel" : "redeliver").click();
        if (cancel) {
            console.at("confirm").click();
        }
        console.showsStatus(console.status("1-1"), "delivering");
        console.notices("conflict");
    }

    /** Those that were selected before are no longer visible. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theSelectionEndsWithTheFilters(boolean sameMessage) {
        api.on(
                LIST,
                call ->
                        call.query().containsKey("business_tag") && !sameMessage
                                ? Api.list(Api.message("2-2", "failed"))
                                : Api.list(
                                        Api.message("1-1", "failed"),
                                        Api.message("2-2", "failed")));
        api.on(REDELIVER, call -> Api.results("2-2", null));
        console.open("/messages");
        console.at("select-1-1").check();
        console.at("filter-business-tag").fill("x");
        console.at("filter-search").click();
        console.page.waitForCondition(() -> api.of(LIST).size() == 2);
        console.showsRows(sameMessage ? new String[] {"1-1", "2-2"} : new String[] {"2-2"});
        assertThat(console.at("redeliver-selected")).isDisabled();
        console.at("select-2-2").check();
        console.at("redeliver-selected").click();
        console.at("confirm").click();
        console.page.waitForCondition(() -> api.of(REDELIVER).size() == 1);
        assertEquals(Set.of("2-2"), ids(api.last(REDELIVER)));
    }

    /** An operation may have been executed although there is no answer, so it is not a failure. */
    @ParameterizedTest
    @CsvSource({
        "redeliver, 503",
        "redeliver, lost",
        "redeliver, item",
        "redeliver, 502",
        "redeliver, 500",
        "redeliver, unreadable",
        "cancel, unreadable",
        "batch, lost",
        "batch, 503",
        "cancel, lost",
        "cancel, 502",
        "detail-cancel, 503",
        "detail-redeliver, lost"
    })
    void anUnknownResultIsNotAFailure(String operation, String kind) {
        boolean detail = operation.startsWith("detail");
        boolean cancel = operation.endsWith("cancel");
        String query = detail ? "GET /messages/1-1" : LIST;
        String status = cancel ? "pending" : "failed";
        api.on(LIST, call -> Api.list(Api.message("1-1", status)));
        detail("1-1", status);
        Consumer<Api.Call> answer =
                call -> {
                    switch (kind) {
                        case "500" -> call.error(500, "INTERNAL_ERROR", "unexpected");
                        case "502" -> call.badGateway();
                        case "503" -> call.error(503, "STORAGE_UNAVAILABLE", "no Redis");
                        case "lost" -> call.lose();
                        case "unreadable" -> call.unreadable();
                        default -> call.ok(Api.results("1-1", "STORAGE_UNAVAILABLE"));
                    }
                };
        String request = cancel ? CANCEL : REDELIVER;
        api.handle(request, answer);
        console.open(detail ? "/messages/1-1" : "/messages");
        Locator place = detail ? console.at("message-detail") : console.row("1-1");
        assertThat(place).isVisible();
        int before = api.of(query).size();
        if (operation.equals("batch")) {
            console.at("select-1-1").check();
            console.at("redeliver-selected").click();
        } else {
            place.getByTestId(cancel ? "cancel" : "redeliver").click();
        }
        if (cancel || operation.equals("batch")) {
            console.at("confirm").click();
        }
        console.noticesThatTheResultIsUnknown();
        console.page.waitForCondition(() -> api.of(query).size() == before + 1);
        console.pause();
        assertEquals(1, api.of(request).size(), "sent again");
        assertThat(place.getByTestId(cancel ? "cancel" : "redeliver")).isEnabled();
    }

    @Test
    void anUnknownResultIsNotAFailureInChineseEither() {
        try (Console chinese = new Console(site, "zh-CN", "Asia/Shanghai")) {
            new Api(chinese.page)
                    .on(LIST, call -> Api.list(Api.message("1-1", "failed")))
                    .handle(REDELIVER, Api.Call::lose);
            chinese.open("/messages");
            chinese.row("1-1").getByTestId("redeliver").click();
            chinese.noticesThatTheResultIsUnknown();
        }
    }

    /** The server itself needs up to 20 seconds for many messages. */
    @Test
    void waitsLongerForAnOperation() {
        console.page.clock().install();
        List<Api.Call> waiting = new ArrayList<>();
        api.on(LIST, call -> Api.list(Api.message("1-1", "failed")));
        api.handle(REDELIVER, waiting::add);
        console.open("/messages");
        console.row("1-1").getByTestId("redeliver").click();
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.page.clock().runFor(25_000);
        console.pause();
        assertThat(console.at("notice")).isHidden();
        waiting.getFirst().ok(Api.results("1-1", null));
        console.notices("done");
    }

    @Test
    void anOperationIsNotCancelledByLeavingThePage() {
        api.on(LIST, call -> Api.list(Api.message("1-1", "failed")));
        api.on("GET /cluster", call -> Api.cluster(true, "node-a"));
        List<Api.Call> waiting = new ArrayList<>();
        List<String> failed = new ArrayList<>();
        console.page.onRequestFailed(request -> failed.add(request.url()));
        api.handle(REDELIVER, waiting::add);
        console.open("/messages");
        console.row("1-1").getByTestId("redeliver").click();
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.at("nav-cluster").click();
        assertThat(console.at("controller")).isVisible();
        assertFalse(failed.stream().anyMatch(url -> url.contains("redeliver")), "" + failed);
        waiting.getFirst().ok(Api.results("1-1", null));
        assertThat(console.at("notice")).isVisible();
    }

    /** Otherwise it covers the next page, or confirms something that is no longer visible. */
    @Test
    void aDialogIsClosedWithItsPage() {
        api.on(LIST, call -> Api.list(Api.message("1-1", "pending")));
        api.on("GET /cluster", call -> Api.cluster(true, "node-a"));
        console.open("/cluster");
        console.at("nav-messages").click();
        console.row("1-1").getByTestId("cancel").click();
        assertThat(console.at("confirm")).isVisible();
        console.page.goBack();
        assertThat(console.at("controller")).isVisible();
        assertThat(console.at("confirm")).isHidden();
        console.at("nav-messages").click();
        console.showsRows("1-1");
        assertThat(console.at("confirm")).isHidden();
        assertEquals(0, api.of(CANCEL).size());
    }

    @Test
    void showsTheDeliveries() {
        long end = 1_798_610_401_623L;
        detail(
                "1-1",
                "failed",
                Api.attempt(2, end - 1_500, end, "failed", "HTTP_500", "server error"),
                Api.attempt(1, null, end - 9_000, "lost", null, null));
        console.open("/messages/1-1");
        assertThat(console.at("attempt-2")).containsText("server error");
        assertThat(console.at("attempt-2")).containsText("HTTP_500");
        assertThat(console.at("attempt-2")).containsText("2026-12-30 14:00:00");
        assertThat(console.at("attempt-2"))
                .containsText(java.util.regex.Pattern.compile("1[,. ]?500|1\\.5"));
        // Its begin is not known, and neither is its duration.
        assertThat(console.at("attempt-1")).containsText("—");
        String known =
                console.at("attempt-1")
                        .innerText()
                        .replace("2026-12-30 13:59:52", "")
                        .replaceFirst("1", "");
        assertFalse(known.matches("(?s).*(\\d|NaN).*"), known);
    }

    @Test
    void aMessageThatHasGoneIsNotCancelled() {
        api.on(LIST, call -> Api.list(Api.message("1-1", "pending")));
        api.handle(CANCEL, call -> call.error(404, "MESSAGE_NOT_FOUND", "no such message"));
        console.open("/messages");
        console.row("1-1").getByTestId("cancel").click();
        console.at("confirm").click();
        console.notices("not-found");
    }

    @Test
    void opensAMessageByItsId() {
        api.on(LIST, call -> Api.list());
        detail("7-9", "delivered");
        console.open("/messages");
        console.at("open-message-id").fill(" 7-9 ");
        console.at("open-message-id").press("Enter");
        console.showsStatus(console.at("message-detail").getByTestId("status"), "delivered");
        assertTrue(console.page.url().endsWith("#/messages/7-9"), console.page.url());
    }

    @Test
    void aMissingMessageIsExplained() {
        api.handle(
                "GET /messages/1-1",
                call -> call.error(404, "MESSAGE_NOT_FOUND", "no such message"));
        console.open("/messages/1-1");
        assertThat(console.at("not-found")).isVisible();
        assertThat(console.at("message-detail")).isHidden();
    }

    /** Otherwise an operation affects another message than the one that is shown. */
    @ParameterizedTest
    @ValueSource(strings = {"late", "503"})
    void anotherMessageDoesNotShowTheDataOfTheFirst(String kind) {
        detail("1-1", "pending");
        List<Api.Call> waiting = new ArrayList<>();
        api.handle(
                "GET /messages/2-2",
                call -> {
                    if (kind.equals("late")) {
                        waiting.add(call);
                    } else {
                        call.error(503, "STORAGE_UNAVAILABLE", "no Redis");
                    }
                });
        console.open("/messages/1-1");
        console.showsStatus(console.at("message-detail").getByTestId("status"), "pending");
        console.at("message-detail").getByTestId("cancel").click();
        assertThat(console.at("confirm")).isVisible();
        console.open("/messages/2-2");
        console.page.waitForCondition(() -> !api.of("GET /messages/2-2").isEmpty());
        assertThat(console.at("confirm")).isHidden();
        assertThat(console.at("message-detail").getByTestId("status")).isHidden();
        assertThat(console.at("message-detail").getByTestId("cancel")).isHidden();
        if (kind.equals("late")) {
            waiting.getFirst()
                    .ok(Map.of("message", Api.message("2-2", "failed"), "attempts", List.of()));
            console.showsStatus(console.at("message-detail").getByTestId("status"), "failed");
        } else {
            assertThat(console.at("error")).isVisible();
        }
    }

    @Test
    void aStorageWithoutDeliveryRecordsIsExplained() {
        api.handle(
                "GET /messages/1-1",
                call ->
                        call.answer(
                                200,
                                Map.of(
                                        "message",
                                        Api.message("1-1", "delivered"),
                                        "attempts",
                                        List.of()),
                                Map.of("X-DelayMesh-Unsupported", "message-queries")));
        console.open("/messages/1-1");
        console.showsStatus(console.at("message-detail").getByTestId("status"), "delivered");
        assertThat(console.at("unsupported")).isVisible();
    }

    /** A browser would send the request for a directory. */
    @ParameterizedTest
    @ValueSource(strings = {".", ".."})
    void aDirectoryIsNoMessage(String id) {
        api.on(LIST, call -> Api.list());
        console.open("/messages");
        assertThat(console.at("empty")).isVisible();
        int before = api.calls.size();
        console.at("open-message-id").fill(id);
        console.at("open-message-id").press("Enter");
        assertThat(console.at("not-found")).isVisible();
        assertEquals(before, api.calls.size());
    }
}
