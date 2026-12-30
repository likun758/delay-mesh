// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The token of the admin API. */
class TokenTest {
    private static final String LIST = "GET /messages";
    private static final String GOOD = "good-token-0123456789";
    private static final String OLD = "old-token-0123456789";

    private final Site site = new Site("/");
    private final Console console = new Console(site);
    private final Api api = new Api(console.page);

    @AfterEach
    void close() {
        try (site) {
            console.close();
        }
    }

    private static Consumer<Api.Call> guarded(Consumer<Api.Call> answer) {
        return call -> {
            if (GOOD.equals(call.token())) {
                answer.accept(call);
            } else {
                call.error(401, "UNAUTHORIZED", "token");
            }
        };
    }

    private void enter(String token) {
        console.at("token-input").fill(token);
        console.at("token-submit").click();
    }

    private void remember(String token) {
        console.page.addInitScript(
                "if (!sessionStorage.getItem('seen')) { sessionStorage.setItem('seen', '1'); sessionStorage.setItem('"
                        + Console.TOKEN_KEY
                        + "', '"
                        + token
                        + "'); }");
    }

    @Test
    void asksForTheTokenAndRepeatsTheQuery() {
        api.handle(LIST, guarded(call -> call.ok(Api.list(Api.message("1-1", "pending")))));
        console.open("/messages?business_tag=x");
        assertThat(console.at("token-input")).isVisible();
        assertThat(console.at("token-input")).hasAttribute("type", "password");
        assertNull(api.last(LIST).token());
        enter("wrong-token-0123456789");
        console.page.waitForCondition(() -> api.of(LIST).size() == 2);
        assertThat(console.at("token-input")).isVisible();
        console.page.waitForCondition(() -> console.token() == null);
        enter("  " + GOOD + " ");
        console.showsRows("1-1");
        assertThat(console.at("token-input")).isHidden();
        assertEquals("x", api.last(LIST).query().get("business_tag"));
        assertEquals(GOOD, console.token());
        assertFalse(console.page.url().contains("token"), console.page.url());
        assertFalse(console.requests.stream().anyMatch(url -> url.contains(GOOD)));
        assertEquals(0, console.page.evaluate("() => localStorage.length"));
        assertEquals("", console.page.evaluate("() => document.cookie"));

        // It lasts as long as the tab.
        console.page.reload();
        console.showsRows("1-1");
        assertThat(console.at("token-input")).isHidden();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  ", "with space inside", "umlaut-ä-0123456789", "汉字-0123456789"})
    void anImpossibleTokenIsNotSent(String token) {
        api.handle(LIST, guarded(call -> call.ok(Api.list())));
        console.open("/messages");
        enter(token);
        assertThat(console.at("token-error")).isVisible();
        console.pause();
        assertEquals(1, api.of(LIST).size());
        assertNull(console.token());
        enter(GOOD);
        assertThat(console.at("empty")).isVisible();
    }

    @Test
    void anOperationIsNotRepeated() {
        remember(OLD);
        api.on(LIST, call -> Api.list(Api.message("1-1", "failed")));
        api.handle("POST /messages/redeliver", guarded(call -> call.ok(Api.results("1-1", null))));
        console.open("/messages");
        console.row("1-1").getByTestId("redeliver").click();
        assertThat(console.at("token-input")).isVisible();
        enter(GOOD);
        assertThat(console.at("token-input")).isHidden();
        console.notices("not-executed");
        console.pause();
        assertEquals(1, api.of("POST /messages/redeliver").size());
        console.row("1-1").getByTestId("redeliver").click();
        console.page.waitForCondition(() -> api.of("POST /messages/redeliver").size() == 2);
        assertEquals(GOOD, api.last("POST /messages/redeliver").token());
    }

    /** An operation with the old token is rejected only after the new one has been entered. */
    @Test
    void aLateRejectionKeepsTheNewToken() {
        remember(OLD);
        List<Api.Call> waiting = new ArrayList<>();
        api.on(LIST, call -> Api.list(Api.message("1-1", "failed")));
        api.handle("POST /messages/redeliver", waiting::add);
        api.handle("GET /cluster", guarded(call -> call.ok(Api.cluster(true, "node-a"))));
        console.open("/messages");
        console.row("1-1").getByTestId("redeliver").click();
        console.page.waitForCondition(() -> waiting.size() == 1);
        console.at("nav-cluster").click();
        assertThat(console.at("token-input")).isVisible();
        enter(GOOD);
        assertThat(console.at("controller")).isVisible();
        waiting.getFirst().error(401, "UNAUTHORIZED", "token");
        console.notices("not-executed");
        console.pause();
        assertThat(console.at("token-input")).isHidden();
        assertEquals(GOOD, console.token());
    }

    /** Otherwise each refresh is another attempt with a wrong token. */
    @Test
    void nothingIsRefreshedWithoutAToken() {
        remember(GOOD);
        api.handle("GET /cluster", guarded(call -> call.ok(Api.cluster(true, "node-a"))));
        console.page.clock().install();
        console.open("/cluster");
        console.control("auto-refresh", "switch").press("Space");
        api.handle("GET /cluster", call -> call.error(401, "UNAUTHORIZED", "token"));
        console.page.clock().runFor(10_000);
        assertThat(console.at("token-input")).isVisible();
        int before = api.of("GET /cluster").size();
        console.page.clock().runFor(35_000);
        console.pause();
        assertEquals(before, api.of("GET /cluster").size());
    }
}
