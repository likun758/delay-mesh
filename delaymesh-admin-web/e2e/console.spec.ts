// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { AxeBuilder } from "@axe-core/playwright";
import type { Page, Route } from "@playwright/test";
import { choose, cluster, expect, list, message, ok, refuse, test, timeWheels } from "./console";

const LIST = "GET /messages";
const REDELIVER = "POST /messages/redeliver";

function redelivered(...ids: string[]) {
  return ok({
    results: ids.map((id) => ({ message_id: id, result: "redelivered", error_code: null })),
  });
}

/** Two pages, and "b" as the message of the second one. */
async function pages(route: Route): Promise<void> {
  const second = new URL(route.request().url()).searchParams.get("cursor") === "two";
  await ok(second ? list([message("b", "failed")]) : list([message("a", "failed")], "two"))(route);
}

test("searches with filters, which the address contains", async ({ page, api }) => {
  api.on(LIST, ok(list([message("1-1", "failed")])));
  await page.goto("/");
  await expect(page.getByTestId("message-1-1")).toBeVisible();
  await choose(page, "filter-status", "Failed");
  await choose(page, "filter-limit", "100");
  await page.getByTestId("filter-business-tag").fill("a&b #1");
  await page.getByTestId("filter-search").click();
  await expect(page).toHaveURL(/status=failed.*limit=100/);
  await expect.poll(() => api.of(LIST).length).toBe(2);
  expect(Object.fromEntries(api.of(LIST)[1]?.url.searchParams ?? [])).toEqual({
    status: "failed",
    business_tag: "a&b #1",
    limit: "100",
  });
  await expect(page.getByTestId("delay-hint")).toBeHidden();
});

test("only a message leads back to the same page of the list", async ({ page, api }) => {
  api
    .on(LIST, pages)
    .on("GET /messages/b", ok({ message: message("b", "failed"), attempts: [] }))
    .on("GET /cluster", ok(cluster));
  await page.goto("/#/messages?business_tag=x");
  await page.getByTestId("page-next").click();
  await page.getByTestId("message-b").getByTestId("open").click();
  await expect(page.getByTestId("message-detail")).toBeVisible();
  await page.getByRole("button", { name: "Back" }).click();
  await expect(page.getByTestId("message-b")).toBeVisible();
  await expect(page.getByTestId("page-previous")).toBeEnabled();

  // The filters change, and going back is like searching again.
  await page.getByTestId("filter-business-tag").fill("y");
  await page.getByTestId("filter-search").click();
  await expect(page.getByTestId("message-a")).toBeVisible();
  await page.goBack();
  await expect(page.getByTestId("filter-business-tag")).toHaveValue("x");
  await expect(page.getByTestId("message-a")).toBeVisible();

  // Reloading the browser begins with the first page.
  await page.getByTestId("page-next").click();
  await expect(page.getByTestId("message-b")).toBeVisible();
  await page.reload();
  await expect(page.getByTestId("message-a")).toBeVisible();
});

test("a page that cannot be loaded can be requested again", async ({ page, api }) => {
  api.on(LIST, pages);
  await page.goto("/");
  await expect(page.getByTestId("message-a")).toBeVisible();
  api.on(LIST, refuse(503, "STORAGE_UNAVAILABLE", "no Redis"));
  await page.getByTestId("page-next").click();
  await expect(page.getByTestId("error")).toContainText("no Redis");
  await expect(page.getByTestId("message-a")).toBeVisible();
  await expect(page.getByTestId("page-previous")).toBeDisabled();
  api.on(LIST, pages);
  await page.getByTestId("retry").click();
  await expect(page.getByTestId("message-b")).toBeVisible();
  await expect(page.getByTestId("error")).toBeHidden();
});

test("an operation repeats the query of the page that is shown", async ({ page, api }) => {
  const waiting: Route[] = [];
  api
    .on(LIST, pages)
    .on("GET /messages/a", ok({ message: message("a", "failed"), attempts: [] }))
    .on(REDELIVER, (route) => void waiting.push(route));
  await page.goto("/");
  await page.getByTestId("message-a").getByTestId("redeliver").click();
  await expect.poll(() => waiting.length).toBe(1);
  await page.getByTestId("message-a").getByTestId("open").click();
  // The same operation must not be sent once more from here.
  await expect(page.getByTestId("redeliver")).toBeDisabled();
  api.on("GET /messages/a", ok({ message: message("a", "pending"), attempts: [] }));
  for (const route of waiting) {
    await redelivered("a")(route);
  }
  await expect(page.getByTestId("notice")).toHaveAttribute("data-value", "done");
  await expect(page.getByTestId("message-detail").getByTestId("status")).toHaveAttribute(
    "data-value",
    "pending",
  );
});

test("after an unknown result the messages stay selected", async ({ page, api }) => {
  api.on(LIST, pages).on(REDELIVER, (route) => route.abort());
  await page.goto("/");
  await page.getByTestId("select-a").check();
  await page.getByTestId("redeliver-selected").click();
  await page.getByTestId("confirm").click();
  await expect(page.getByTestId("notice")).toHaveAttribute("data-value", "unknown");
  await expect.poll(() => api.of(LIST).length).toBe(2);
  await expect(page.getByTestId("select-a")).toBeChecked();
  expect(api.of(REDELIVER)).toHaveLength(1);
});

test("one input for the token, whatever is refused meanwhile", async ({ page, api }) => {
  await page.goto("/");
  const refused = refuse(401, "UNAUTHORIZED", "token");
  api
    .on(LIST, ok(list([message("a", "failed")])))
    .on("GET /timewheels", refused)
    .on("GET /cluster", refused);
  await page.getByTestId("nav-timewheels").click();
  await expect(page.getByTestId("token-input")).toHaveCount(1);
  await page.goto("/#/cluster");
  // Nothing is sent without a token any more.
  await expect(page.getByRole("heading", { name: "Cluster" })).toBeAttached();
  expect(api.of("GET /cluster")).toHaveLength(0);
  api.on("GET /cluster", ok(cluster));
  await page.getByTestId("token-input").fill("some-token");
  await page.getByTestId("token-input").press("Enter");
  await expect(page.getByTestId("controller")).toHaveText("node-a");
  expect(api.of("GET /cluster").map(({ token }) => token)).toEqual(["some-token"]);
  await expect(page.getByTestId("token-input")).toBeHidden();
});

test("a dialog gives the page back, however it is closed", async ({ page, api }) => {
  api
    .on(LIST, ok(list([message("1-1", "pending")])))
    .on("GET /cluster", ok(cluster))
    .on("DELETE /messages/1-1", ok(message("1-1", "cancelled")));
  await page.goto("/#/cluster");
  await page.getByTestId("nav-messages").click();
  const cancel = page.getByTestId("message-1-1").getByTestId("cancel");
  for (const close of ["Escape", "Enter"]) {
    await cancel.press("Enter");
    await expect(page.getByTestId("confirm")).toBeVisible();
    // Enter is pressed once more on whatever has the focus, which must not confirm anything.
    await page.keyboard.press(close);
    if (close === "Enter") {
      await page.getByTestId("confirm-cancel").click();
    }
    await expect(page.getByTestId("confirm")).toBeHidden();
    await expect(cancel).toBeFocused();
    await expect(page.locator("body")).toHaveCSS("overflow", "visible");
  }
  await cancel.click();
  await expect(page.getByTestId("confirm")).toBeVisible();
  await page.goBack();
  await expect(page.getByTestId("controller")).toBeVisible();
  await expect(page.getByTestId("confirm")).toBeHidden();
  await expect(page.locator("body")).toHaveCSS("overflow", "visible");
  expect(api.of("DELETE /messages/1-1")).toHaveLength(0);
});

test("reduces the time wheels", async ({ page, api }) => {
  api.on("GET /timewheels", ok(timeWheels)).on("GET /cluster", ok(cluster));
  api.on(
    "POST /timewheels/shrink",
    refuse(409, "NODE_COUNT_MISMATCH", "The number of ready nodes is 1"),
  );
  await page.goto("/#/timewheels");
  await expect(page.getByTestId("timewheel-1").getByTestId("inflight")).toHaveText("—");
  await page.getByTestId("shrink").click();
  await expect(page.getByTestId("shrink-ready-count")).toHaveText("1");
  await page.getByTestId("shrink-node-count").fill("3");
  await page.getByTestId("confirm").click();
  await expect(page.getByTestId("shrink-error")).toContainText("The number of ready nodes is 1");
  await expect.poll(() => api.of("GET /cluster").length).toBe(2);
  api.on("POST /timewheels/shrink", ok({ tw_ids: ["8"] }));
  await page.getByTestId("shrink-node-count").fill("1");
  await page.getByTestId("confirm").click();
  await expect(page.getByTestId("confirm")).toBeHidden();
  await expect(page.getByTestId("notice")).toContainText("8");
  expect(api.of("POST /timewheels/shrink").map(({ body }) => body)).toEqual([
    { node_count: 3 },
    { node_count: 1 },
  ]);
});

function later(delay: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, delay));
}

test("a double click redelivers one message, however fast the answers are", async ({
  page,
  api,
}) => {
  for (const [operation, query] of [
    [10, 150],
    [10, 5],
    [0, 0],
  ] as const) {
    const shown = list([
      message("1-1", "failed"),
      message("1-2", "failed"),
      message("1-3", "failed"),
    ]);
    api
      .on(LIST, async (route) => {
        await later(query);
        await ok(shown)(route);
      })
      .on(REDELIVER, async (route) => {
        await later(operation);
        await redelivered(...route.request().postDataJSON().message_ids)(route);
      });
    await page.goto("about:blank");
    await page.goto("/");
    await page.getByTestId("message-1-2").getByTestId("redeliver").click();
    await later(150);
    // The notice moves the rows down, and the first message can be below the pointer now.
    const box = await page.getByTestId("message-1-1").getByTestId("redeliver").boundingBox();
    if (!box) {
      throw new Error("There is no button");
    }
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await page.mouse.down({ clickCount: 2 });
    await page.mouse.up({ clickCount: 2 });
    await later(300);
    expect(api.of(REDELIVER).map(({ body }) => body)).toEqual([{ message_ids: ["1-2"] }]);
    api.requests.length = 0;
  }
});

test("a double click opens a dialog without confirming it", async ({ page, api }) => {
  api.on(LIST, ok(list([message("1-1", "pending")])));
  await page.goto("/");
  await page.getByTestId("message-1-1").getByTestId("cancel").click();
  const box = await page.getByTestId("confirm").boundingBox();
  if (!box) {
    throw new Error("There is no button");
  }
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.down({ clickCount: 2 });
  await page.mouse.up({ clickCount: 2 });
  await later(300);
  await expect(page.getByTestId("confirm")).toBeVisible();
  expect(api.of("DELETE /messages/1-1")).toHaveLength(0);
});

test("nothing is done with rows that are being replaced", async ({ page, api }) => {
  const waiting: Route[] = [];
  api
    .on(LIST, ok(list([message("1-1", "failed"), message("1-2", "pending")])))
    .on("GET /messages/1-1", ok({ message: message("1-1", "failed"), attempts: [] }))
    .on(REDELIVER, redelivered("1-1"));
  const hold = (route: Route) => void waiting.push(route);
  await page.goto("/");
  await page.getByTestId("select-1-1").check();
  api.on(LIST, hold);
  await page.getByTestId("message-1-1").getByTestId("redeliver").press("Enter");
  await expect(page.getByTestId("notice")).toHaveAttribute("data-value", "done");
  await expect.poll(() => waiting.length).toBe(1);
  await expect(page.getByTestId("message-1-1").getByTestId("redeliver")).toBeDisabled();
  await expect(page.getByTestId("message-1-2").getByTestId("cancel")).toBeDisabled();
  await expect(page.getByTestId("redeliver-selected")).toBeDisabled();
  for (const route of waiting) {
    await ok(list([message("1-1", "failed")]))(route);
  }
  // It has failed again. The keyboard still works, also twice in a row.
  await page.getByTestId("message-1-1").getByTestId("redeliver").press("Enter");
  await expect.poll(() => api.of(REDELIVER).length).toBe(2);

  await page.goto("/#/messages/1-1");
  await expect(page.getByTestId("message-detail").getByTestId("redeliver")).toBeEnabled();
  waiting.length = 0;
  api.on("GET /messages/1-1", hold);
  await page.getByTestId("message-detail").getByTestId("redeliver").press("Space");
  await expect.poll(() => waiting.length).toBe(1);
  await expect(page.getByTestId("notice")).toHaveAttribute("data-value", "done");
  await expect(page.getByTestId("message-detail").getByTestId("redeliver")).toBeDisabled();
});

test("the time wheels can be reduced while they are refreshed", async ({ page, api }) => {
  api.on("GET /timewheels", () => {}).on("GET /cluster", () => {});
  await page.goto("/#/timewheels");
  await expect.poll(() => api.of("GET /timewheels").length).toBe(1);
  await page.getByTestId("shrink").click();
  await expect(page.getByTestId("confirm")).toBeEnabled();
});

test("a page turn takes the selection away before it can be sent", async ({ page, api }) => {
  const waiting: Route[] = [];
  api.on(LIST, pages);
  await page.goto("/");
  await page.getByTestId("select-a").check();
  await expect(page.getByTestId("redeliver-selected")).toBeEnabled();
  api.on(LIST, (route) => void waiting.push(route));
  await page.getByTestId("page-next").click();
  await expect.poll(() => waiting.length).toBe(1);
  await expect(page.getByTestId("redeliver-selected")).toBeDisabled();
  await page.getByTestId("select-a").uncheck();
  await page.getByTestId("select-a").check();
  for (const route of waiting) {
    await pages(route);
  }
  await expect(page.getByTestId("message-b")).toBeVisible();
  await expect(page.getByTestId("redeliver-selected")).toBeDisabled();
});

test("a dialog ends with its rows, whatever loads them again", async ({ page, api }) => {
  const before = [message("1-1", "failed"), message("1-2", "failed"), message("1-3", "pending")];
  for (const batch of [true, false]) {
    api.on(LIST, ok(list(before)));
    await page.goto("about:blank");
    await page.goto("/");
    if (batch) {
      await page.getByTestId("select-1-1").check();
      await page.getByTestId("select-1-2").check();
      await page.getByTestId("redeliver-selected").click();
    } else {
      await page.getByTestId("message-1-3").getByTestId("cancel").click();
    }
    await expect(page.getByTestId("confirm")).toBeVisible();
    // The same rows keep it.
    const sent = api.of(LIST).length;
    await page.getByTestId("filter-search").dispatchEvent("click");
    await expect.poll(() => api.of(LIST).length).toBe(sent + 1);
    await expect(page.getByTestId("message-1-1").locator("xpath=ancestor::table")).toHaveAttribute(
      "aria-busy",
      "false",
    );
    await expect(page.getByTestId("confirm")).toBeVisible();
    api.on(LIST, ok(list([message("1-1", "failed"), message("1-2", "delivered")])));
    await page.getByTestId("filter-search").dispatchEvent("click");
    await expect(page.getByTestId("confirm")).toBeHidden();
  }
});

test("the only input of a dialog has the focus", async ({ page, api }) => {
  api.on("GET /timewheels", ok(timeWheels)).on("GET /cluster", ok(cluster));
  await page.goto("/#/timewheels");
  await page.getByTestId("shrink").click();
  await expect(page.getByTestId("shrink-node-count")).toBeFocused();
  // It keeps the focus, also when the opening has ended.
  await page.waitForTimeout(500);
  await page.keyboard.type("2");
  await expect(page.getByTestId("shrink-node-count")).toHaveValue("2");
  await page.keyboard.press("Escape");
  api.on("GET /cluster", refuse(401, "UNAUTHORIZED", "token"));
  await page.getByTestId("nav-cluster").click();
  await expect(page.getByTestId("token-input")).toBeFocused();
  await page.waitForTimeout(500);
  await page.keyboard.type("abc");
  await expect(page.getByTestId("token-input")).toHaveValue("abc");
});

test("incomplete rows are an error instead of a broken table", async ({ page, api }) => {
  api.on(LIST, ok({ items: [{ message_id: "1-1" }], next_cursor: null, has_more: false }));
  await page.goto("/");
  await expect(page.getByTestId("error")).toBeVisible();
  await expect(page.getByTestId("message-1-1")).toHaveCount(0);
});

async function violations(page: Page) {
  // Animations change the contrast for a moment.
  await page.waitForTimeout(500);
  const { violations: found } = await new AxeBuilder({ page }).analyze();
  return found.map(({ id, nodes }) => ({ id, nodes: nodes.map((node) => node.html) }));
}

test("is accessible", async ({ page, api }) => {
  const states = ["pending", "delivering", "delivered", "failed", "cancelled"] as const;
  api
    .on(LIST, ok(list(states.map((state) => message(state, state)))))
    .on(REDELIVER, refuse(400, "INVALID_ARGUMENT", "no"))
    .on("GET /messages/failed", ok({ message: message("failed", "failed"), attempts: [] }))
    .on("GET /timewheels", refuse(503, "STORAGE_UNAVAILABLE", "no Redis"))
    .on("GET /cluster", ok({ ...cluster, connected: false }));
  await page.goto("/");
  await page.getByTestId("message-failed").getByTestId("redeliver").click();
  await expect(page.getByTestId("notice")).toBeVisible();
  await page.getByTestId("filter-from").fill("wrong");
  await page.getByTestId("filter-search").click();
  await expect(page.getByTestId("filter-error")).toBeVisible();
  expect(await violations(page)).toEqual([]);
  await page.goto("/#/messages/failed");
  await expect(page.getByTestId("message-detail")).toBeVisible();
  expect(await violations(page)).toEqual([]);
  await page.goto("/#/timewheels");
  await expect(page.getByTestId("error")).toBeVisible();
  expect(await violations(page)).toEqual([]);
  await page.goto("/#/cluster");
  await expect(page.getByTestId("stale")).toBeVisible();
  expect(await violations(page)).toEqual([]);
});
