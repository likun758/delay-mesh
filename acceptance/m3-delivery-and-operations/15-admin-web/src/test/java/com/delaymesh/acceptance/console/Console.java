// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Locator;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** The console in a browser window of its own, which notices everything that must not happen. */
final class Console implements AutoCloseable {
    /** Its start takes seconds, so all tests share it. They run one after the other. */
    private static final class Chrome {
        // The browser of this computer is used, so nothing has to be downloaded.
        static final Playwright PLAYWRIGHT =
                Playwright.create(
                        new Playwright.CreateOptions()
                                .setEnv(Map.of("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD", "1")));
        static final Browser BROWSER =
                PLAYWRIGHT.chromium().launch(new BrowserType.LaunchOptions().setChannel("chrome"));

        static {
            Runtime.getRuntime().addShutdownHook(new Thread(PLAYWRIGHT::close));
        }
    }

    static final String TOKEN_KEY = "delaymesh.admin.token";

    private final BrowserContext context;
    private final Site site;
    private final List<String> faults = new ArrayList<>();

    /** The URLs of all requests. */
    final List<String> requests = new ArrayList<>();

    final Page page;

    Console(Site site) {
        this(site, "en-US", "Asia/Shanghai");
    }

    Console(Site site, String language, String timeZone) {
        this.site = site;
        context =
                Chrome.BROWSER.newContext(
                        new Browser.NewContextOptions()
                                .setLocale(language)
                                .setTimezoneId(timeZone)
                                .setViewportSize(1400, 900));
        context.setDefaultTimeout(10_000);
        page = context.newPage();
        page.onPageError(faults::add);
        page.onRequest(request -> requests.add(request.url()));
        page.onConsoleMessage(message -> {
            if (message.text().contains("token-0123456789")) {
                faults.add("A token is logged");
            }
            // Chrome reports each status of 400 and above and each failed connection by itself.
            if (message.type().equals("error")
                    && !message.text().startsWith("Failed to load resource")) {
                faults.add(message.text());
            }
        });
        page.addInitScript(
                "window.injected = 0;"
                        + "document.addEventListener('securitypolicyviolation', e => console.error('CSP ' + e.violatedDirective + ' ' + e.blockedURI));");
    }

    /** Opens a path of the console, for example {@code /messages}. */
    Console open(String path) {
        page.navigate(site.url() + "#" + path);
        return this;
    }

    Locator at(String testId) {
        return page.getByTestId(testId);
    }

    Locator row(String messageId) {
        return at("message-" + messageId);
    }

    /** The element that shows the status of a message in the list. */
    Locator status(String messageId) {
        return row(messageId).getByTestId("status");
    }

    void showsStatus(Locator status, String value) {
        assertThat(status).hasAttribute("data-value", value);
    }

    /** The meaning of the last result, whatever its text is. */
    void notices(String value) {
        showsStatus(at("notice"), value);
    }

    /** Whoever reads that something has failed does it again. */
    void noticesThatTheResultIsUnknown() {
        notices("unknown");
        assertThat(at("notice"))
                .not()
                .containsText(Pattern.compile("fail|失败", Pattern.CASE_INSENSITIVE));
    }

    void showsRows(String... messageIds) {
        assertThat(page.locator("[data-testid^=message-]")).hasCount(messageIds.length);
        for (String id : messageIds) {
            assertThat(row(id)).isVisible();
        }
    }

    /** The part of a component that is operated, for example its {@code combobox}. */
    Locator control(String testId, String role) {
        return page.locator(
                "[data-testid=%1$s][role=%2$s], [data-testid=%1$s] [role=%2$s]"
                        .formatted(testId, role));
    }

    /** Chooses an entry with the keyboard only. */
    void choose(String testId, int position) {
        Locator box = control(testId, "combobox");
        box.focus();
        page.keyboard().press("Enter");
        Locator option = page.locator("[role=option]:visible").nth(position);
        assertThat(option).isVisible();
        String wanted = option.getAttribute("id");
        for (int i = 0; i < 20 && !wanted.equals(box.getAttribute("aria-activedescendant")); i++) {
            page.keyboard().press("ArrowDown");
            page.waitForTimeout(30);
        }
        assertThat(box).hasAttribute("aria-activedescendant", wanted);
        page.keyboard().press("Enter");
        assertThat(option).isHidden();
    }

    String token() {
        return (String) page.evaluate("key => sessionStorage.getItem(key)", TOKEN_KEY);
    }

    /** Waits a moment in which nothing may happen. */
    void pause() {
        page.waitForTimeout(400);
    }

    @Override
    public void close() {
        try {
            assertEquals(List.of(), faults, "errors in the browser");
        } finally {
            context.close();
        }
    }
}
