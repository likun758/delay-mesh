// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { test as base, expect, type Page, type Route } from "@playwright/test";
import type { components } from "../src/generated/api";

type Schemas = components["schemas"];
type Answer = (route: Route) => Promise<void> | void;

const TIME = 1_798_610_400_123;

/** Simulated answers of the admin API, for example to "GET /messages". */
export class Api {
  readonly requests: { name: string; url: URL; token: string | undefined; body: unknown }[] = [];
  private readonly answers = new Map<string, Answer>();

  async receive(route: Route): Promise<void> {
    const request = route.request();
    const url = new URL(request.url());
    const name = `${request.method()} ${url.pathname.replace("/admin/v1", "")}`;
    this.requests.push({
      name,
      url,
      token: request.headers()["authorization"]?.replace("Bearer ", ""),
      body: request.postDataJSON(),
    });
    const answer = this.answers.get(name) ?? refuse(500, "NOT_EXPECTED", name);
    await answer(route);
  }

  on(name: string, answer: Answer): this {
    this.answers.set(name, answer);
    return this;
  }

  of(name: string) {
    return this.requests.filter((request) => request.name === name);
  }
}

export function ok(content: unknown, headers: Record<string, string> = {}): Answer {
  return (route) => route.fulfill({ json: content, headers });
}

export function refuse(status: number, code: string, explanation: string): Answer {
  return (route) =>
    route.fulfill({
      status,
      headers: { "X-Request-Id": "request-7" },
      json: { code, message: explanation, request_id: "request-7" },
    });
}

export function message(
  id: string,
  status: Schemas["MessageStatus"],
  more: Partial<Schemas["Message"]> = {},
): Schemas["Message"] {
  return {
    message_id: id,
    status,
    sink_type: "http",
    business_tag: "order",
    created_at: TIME - 60_000,
    deliver_at: TIME,
    next_attempt_at: TIME,
    delivered_at: null,
    retry_count: 0,
    last_error: status === "failed" ? "HTTP 500" : null,
    ...more,
  };
}

export function list(items: Schemas["Message"][], next: string | null = null) {
  return { items, next_cursor: next, has_more: next !== null } satisfies Schemas["MessageList"];
}

export const timeWheels: Schemas["TimeWheelList"] = {
  updated_at: TIME,
  connected: true,
  items: [
    {
      tw_id: "1",
      leader: "node-a",
      follower: null,
      epoch: 3,
      status: "running",
      lifecycle: "active",
      pending: 12,
      inflight: null,
    },
  ],
};

export const cluster: Schemas["Cluster"] = {
  updated_at: TIME,
  connected: true,
  controller: "node-a",
  nodes: ["ready", "not_ready"].map((status, index) => ({
    node_id: `node-${index}`,
    host: "10.0.0.1",
    status,
    started_at: TIME,
    leaders: 4,
    followers: 3,
  })),
};

/** A page that must not report any error, with an API that a test decides about. */
export const test = base.extend<{ api: Api }>({
  api: async ({ page }, use) => {
    const api = new Api();
    const faults: string[] = [];
    page.on("pageerror", (error) => faults.push(error.message));
    page.on("console", (entry) => {
      // Chrome reports each answer above 400 by itself.
      if (entry.type() === "error" && !entry.text().startsWith("Failed to load resource")) {
        faults.push(entry.text());
      }
    });
    await page.route("**/admin/v1/**", (route) => api.receive(route));
    await use(api);
    expect(faults).toEqual([]);
  },
});

export async function choose(page: Page, testId: string, option: string): Promise<void> {
  await page.getByTestId(testId).getByRole("combobox").press("Enter");
  await page.getByRole("option", { name: option, exact: true }).click();
}

export { expect };
