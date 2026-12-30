// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { beforeEach, describe, expect, test, vi } from "vitest";
import {
  cancelMessage,
  finishedOperations,
  notice,
  redeliverMessage,
  redeliverMessages,
  runningOperation,
  shrinkTimeWheels,
} from "./operations";
import { tokenRequired } from "./token";

const fetch = vi.hoisted(() => {
  const mock = vi.fn<(request: Request) => Promise<Response>>();
  globalThis.fetch = mock as typeof globalThis.fetch;
  return mock;
});

function respond(status: number, content: unknown): void {
  fetch.mockImplementation(() =>
    Promise.resolve(
      new Response(JSON.stringify(content), { status, headers: { "X-Request-Id": "r-1" } }),
    ),
  );
}

function refuse(status: number, code: string): void {
  respond(status, { code, message: "it has failed", request_id: "r-1" });
}

beforeEach(() => {
  fetch.mockReset();
  sessionStorage.clear();
  tokenRequired.value = false;
  notice.value = undefined;
});

describe("an operation without a result", () => {
  test.each([
    [401, "UNAUTHORIZED", "not-executed"],
    [404, "MESSAGE_NOT_FOUND", "not-found"],
    [404, "INVALID_ARGUMENT", "error"],
    [409, "MESSAGE_STATE_CONFLICT", "conflict"],
    [400, "INVALID_ARGUMENT", "error"],
    [413, "PAYLOAD_TOO_LARGE", "error"],
    [500, "INTERNAL_ERROR", "unknown"],
    [503, "STORAGE_UNAVAILABLE", "unknown"],
    [503, "LEADER_UNAVAILABLE", "unknown"],
  ])("%i %s means %s", async (status, code, outcome) => {
    refuse(status, code);
    await cancelMessage("1-1");
    expect(notice.value?.outcome).toBe(outcome);
    expect(notice.value?.text).toContain("1-1");
    expect(fetch).toHaveBeenCalledTimes(1);
  });

  test("shows the explanation, the code and the request of an error", async () => {
    refuse(400, "INVALID_ARGUMENT");
    await redeliverMessage("1-1");
    expect(notice.value?.text).toContain("it has failed");
    expect(notice.value?.details).toContain("INVALID_ARGUMENT");
    expect(notice.value?.details).toContain("r-1");
  });

  test("never sounds like a failure if it may have been executed", async () => {
    refuse(503, "STORAGE_UNAVAILABLE");
    await redeliverMessages(["1-1", "1-2"]);
    expect(notice.value?.outcome).toBe("unknown");
    expect(`${notice.value?.text} ${notice.value?.details}`).not.toMatch(/fail/i);
  });

  test.each([
    ["a lost connection", () => fetch.mockRejectedValue(new TypeError("Failed to fetch"))],
    ["an empty object", () => respond(200, {})],
    ["the state before", () => respond(200, { message_id: "1-1", status: "pending" })],
    ["an answer of something else", () => respond(404, "not here")],
  ])("%s does not tell what has happened", async (_, answer) => {
    answer();
    await cancelMessage("1-1");
    expect(notice.value?.outcome).toBe("unknown");
    expect(fetch).toHaveBeenCalledTimes(1);
  });
});

test("only one operation runs at a time", async () => {
  const waiting: ((response: Response) => void)[] = [];
  fetch.mockReturnValue(new Promise((resolve) => waiting.push(resolve)));
  const before = finishedOperations.value;
  const first = redeliverMessage("1-1");
  expect(runningOperation.value).toContain("1-1");
  expect(await redeliverMessage("1-1")).toBeUndefined();
  expect(await cancelMessage("1-2")).toBeUndefined();
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(finishedOperations.value).toBe(before);
  waiting[0]?.(
    Response.json({ results: [{ message_id: "1-1", result: "redelivered", error_code: null }] }),
  );
  expect((await first)?.outcome).toBe("done");
  expect(runningOperation.value).toBeUndefined();
  expect(finishedOperations.value).toBe(before + 1);
});

test("explains the result of each message", async () => {
  const codes = {
    a: null,
    b: "STORAGE_UNAVAILABLE",
    c: "INTERNAL_ERROR",
    d: "LEADER_UNAVAILABLE",
    e: "MESSAGE_STATE_CONFLICT",
    f: "MESSAGE_NOT_FOUND",
    g: "CAPACITY_EXCEEDED",
    h: "SOMETHING_NEW",
  };
  respond(200, {
    results: Object.entries(codes).map(([id, code]) => ({
      message_id: id,
      result: code === null ? "redelivered" : "rejected",
      error_code: code,
    })),
  });
  // The server says nothing about the last one.
  await redeliverMessages([...Object.keys(codes), "i"]);
  expect(notice.value?.outcome).toBe("done");
  expect(notice.value?.messages?.map(({ messageId, outcome }) => [messageId, outcome])).toEqual([
    ["a", "done"],
    ["b", "unknown"],
    ["c", "unknown"],
    ["d", "not-executed"],
    ["e", "conflict"],
    ["f", "not-found"],
    ["g", "error"],
    ["h", "error"],
    ["i", "unknown"],
  ]);
});

test("the result of a single message is that of the operation", async () => {
  respond(200, {
    results: [{ message_id: "1-1", result: "rejected", error_code: "LEADER_UNAVAILABLE" }],
  });
  await redeliverMessage("1-1");
  expect(notice.value).toMatchObject({ outcome: "not-executed" });
  expect(notice.value?.messages).toBeUndefined();
});

test("names the time wheels that retire", async () => {
  respond(200, { tw_ids: ["7", "9"] });
  await shrinkTimeWheels(2);
  expect(notice.value?.outcome).toBe("done");
  expect(notice.value?.text).toContain("7, 9");
  respond(200, { tw_ids: [] });
  await shrinkTimeWheels(2);
  expect(notice.value?.outcome).toBe("nothing-to-shrink");
});
