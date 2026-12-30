// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.microsoft.playwright.Locator;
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
        assertThat(console.row("1-1").getByTestId("cancel")).hasCount(cancel);
        assertThat(console.row("1-1").getByTestId("redeliver")).hasCount(redeliver);
        if (redeliver == 1) {
            assertThat(console.at("select-1-1")).isEnabled();
        } else {
            assertThat(console.at("select-1-1")).isDisabled();
        }
        console.row("1-1").getByTestId("open").click();
        Locator detail = console.at("message-detail");
        console.showsStatus(detail.getByTestId("status"), status);
        assertThat(detail.getByTestId("cancel")).hasCount(cancel);
        assertThat(detail.getByTestId("redeliver")).hasCount(redeliver);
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
        assertThat(console.at("notice")).isVisible();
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

    @Test
    void redeliversTheSelectedMessages() {
        List<Map<String, Object>> before =
                List.of(
                        Api.message("1-1", "failed"),
                        Api.message("1-2", "failed"),
                        Api.message("1-3", "failed"),
                        Api.message("1-4", "failed"),
                        Api.message("1-5", "failed"),
                        Api.message("1-6", "delivered"));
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
                            "MESSAGE_NOT_FOUND");
                });
        console.open("/messages");
        assertThat(console.at("redeliver-selected")).isDisabled();
        for (String id : List.of("1-1", "1-2", "1-3", "1-4")) {
            console.at("select-" + id).check();
        }
        console.at("redeliver-selected").click();
        console.pause();
        assertEquals(0, api.of(REDELIVER).size());
        console.at("confirm").click();
        console.showsStatus(console.status("1-1"), "pending");
        assertEquals(Set.of("1-1", "1-2", "1-3", "1-4"), ids(api.last(REDELIVER)));

        assertThat(console.page.locator("[data-testid^=result-]")).hasCount(4);
        Set<String> texts = new HashSet<>();
        for (String id : List.of("1-1", "1-2", "1-3", "1-4")) {
            texts.add(console.at("result-" + id).innerText().replace(id, ""));
        }
        assertEquals(4, texts.size(), "each result has its own explanation: " + texts);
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
        assertThat(console.at("notice")).containsText("state");
    }

    /** An operation may have been executed although there is no answer, so it is not a failure. */
    @ParameterizedTest
    @ValueSource(strings = {"503", "lost", "item"})
    void anUnknownResultIsNotAFailure(String kind) {
        api.on(LIST, call -> Api.list(Api.message("1-1", "failed")));
        api.handle(
                REDELIVER,
                call -> {
                    switch (kind) {
                        case "503" -> call.error(503, "STORAGE_UNAVAILABLE", "no Redis");
                        case "lost" -> call.lose();
                        default -> call.ok(Api.results("1-1", "STORAGE_UNAVAILABLE"));
                    }
                });
        console.open("/messages");
        console.showsRows("1-1");
        int before = api.of(LIST).size();
        console.row("1-1").getByTestId("redeliver").click();
        assertThat(console.at("notice")).containsText("may have been");
        console.page.waitForCondition(() -> api.of(LIST).size() == before + 1);
        console.pause();
        assertEquals(1, api.of(REDELIVER).size(), "sent again");
        assertThat(console.row("1-1").getByTestId("redeliver")).isEnabled();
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
        assertThat(console.at("message-detail")).hasCount(0);
    }
}
