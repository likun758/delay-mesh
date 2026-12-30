// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { readToken, saveToken, tokenRequired } from "../token";
import {
  getCluster,
  getMessage,
  OPERATION_TIMEOUT,
  QUERY_TIMEOUT,
  redeliverMessages,
} from "./admin";

const fetch = vi.hoisted(() => {
  const mock = vi.fn<(request: Request) => Promise<Response>>();
  globalThis.fetch = mock as typeof globalThis.fetch;
  // The Request of happy-dom does not know about caching.
  globalThis.Request = class extends Request {
    constructor(input: RequestInfo | URL, init?: RequestInit) {
      super(input, init);
      Object.defineProperty(this, "cache", { value: init?.cache });
    }
  };
  window.DELAYMESH_CONFIG = { apiBaseUrl: "http://api.test/base//" };
  return mock;
});
const CLUSTER = { updated_at: 1, connected: true, controller: null, nodes: [] };
const signal = new AbortController().signal;

function respond(status: number, body: string, headers = {}): void {
  fetch.mockImplementation(() =>
    Promise.resolve(new Response(body, { status, headers: { "X-Request-Id": "r-1", ...headers } })),
  );
}

/** Never answers, like fetch until the request is aborted. */
function hang(): void {
  fetch.mockImplementation(
    (request) =>
      new Promise((_, reject) => {
        request.signal.addEventListener("abort", () => reject(new Error("aborted")));
      }),
  );
}

beforeEach(() => {
  fetch.mockReset();
  sessionStorage.clear();
  tokenRequired.value = false;
});
afterEach(() => {
  vi.useRealTimers();
});

test("sends the token to the configured address, without following it elsewhere", async () => {
  saveToken("secret");
  respond(200, JSON.stringify(CLUSTER));
  expect(await getCluster(signal)).toEqual({
    type: "ok",
    data: CLUSTER,
    unsupported: false,
    status: 200,
    requestId: "r-1",
  });
  const request = fetch.mock.calls[0]?.[0];
  expect(request?.url).toBe("http://api.test/base/admin/v1/cluster");
  expect(request?.headers.get("Authorization")).toBe("Bearer secret");
  expect(request?.redirect).toBe("error");
  expect(request?.cache).toBe("no-store");
});

test("sends no header without a token", async () => {
  respond(200, JSON.stringify(CLUSTER));
  await getCluster(signal);
  expect(fetch.mock.calls[0]?.[0].headers.has("Authorization")).toBe(false);
});

test("encodes the ID of a message", async () => {
  respond(200, "{}");
  await getMessage("../a?b#c%", signal);
  expect(fetch.mock.calls[0]?.[0].url).toBe(
    "http://api.test/base/admin/v1/messages/..%2Fa%3Fb%23c%25",
  );
});

test("notices that the storage does not support queries", async () => {
  respond(200, JSON.stringify(CLUSTER), { "X-DelayMesh-Unsupported": "message-queries" });
  expect(await getCluster(signal)).toMatchObject({ type: "ok", unsupported: true });
});

test("passes on the explanation of the server", async () => {
  respond(503, JSON.stringify({ code: "STORAGE_UNAVAILABLE", message: "no", request_id: "r-1" }));
  expect(await getCluster(signal)).toEqual({
    type: "problem",
    problem: {
      reason: "refused",
      status: 503,
      code: "STORAGE_UNAVAILABLE",
      message: "no",
      requestId: "r-1",
    },
  });
});

test.each([
  [502, "<h1>Bad Gateway</h1>"],
  [404, "null"],
  [400, '{"code":7}'],
  [200, "<h1>Sign in</h1>"],
  [200, '{"nodes'],
  [200, "null"],
  [200, "{}"],
  [200, ""],
  [200, JSON.stringify({ ...CLUSTER, nodes: [{ node_id: "a" }] })],
])("does not trust the answer %i %j", async (status, body) => {
  respond(status, body);
  expect(await getCluster(signal)).toEqual({
    type: "problem",
    problem: { reason: "unreadable", status, requestId: "r-1" },
  });
});

test("explains a lost connection", async () => {
  fetch.mockRejectedValue(new TypeError("Failed to fetch"));
  expect(await getCluster(signal)).toEqual({ type: "problem", problem: { reason: "network" } });
});

test("asks for a token after 401, whatever its content is", async () => {
  saveToken("old");
  respond(401, "<h1>Unauthorized</h1>");
  expect(await getCluster(signal)).toEqual({ type: "unauthorized" });
  expect(readToken()).toBeUndefined();
  expect(tokenRequired.value).toBe(true);
});

test("asks for a token after 401, even if the rest of the answer is lost", async () => {
  saveToken("old");
  const body = new ReadableStream({
    start: (controller) => controller.error(new TypeError("network error")),
  });
  fetch.mockResolvedValue(new Response(body, { status: 401 }));
  expect(await getCluster(signal)).toEqual({ type: "unauthorized" });
  expect(tokenRequired.value).toBe(true);
});

test("a late 401 does not remove a newer token", async () => {
  saveToken("old");
  const waiting: ((response: Response) => void)[] = [];
  fetch.mockReturnValue(new Promise((resolve) => waiting.push(resolve)));
  const reply = getCluster(signal);
  saveToken("new");
  waiting[0]?.(new Response("{}", { status: 401 }));
  expect(await reply).toEqual({ type: "unauthorized" });
  expect(readToken()).toBe("new");
  expect(tokenRequired.value).toBe(false);
});

test("waits longer for an operation than for a query", async () => {
  expect([QUERY_TIMEOUT, OPERATION_TIMEOUT]).toEqual([15_000, 30_000]);
  vi.useFakeTimers();
  hang();
  const settled: string[] = [];
  const query = getCluster(signal).then((reply) => (settled.push("query"), reply));
  const operation = redeliverMessages(["1-1"]).then((reply) => (settled.push("operation"), reply));
  await vi.advanceTimersByTimeAsync(QUERY_TIMEOUT - 1);
  expect(settled).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(settled).toEqual(["query"]);
  await vi.advanceTimersByTimeAsync(OPERATION_TIMEOUT - QUERY_TIMEOUT);
  expect(settled).toEqual(["query", "operation"]);
  expect(await query).toEqual({ type: "problem", problem: { reason: "timeout" } });
  expect(await operation).toEqual({ type: "problem", problem: { reason: "timeout" } });
});
