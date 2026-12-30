// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { afterEach, beforeEach, expect, test } from "vitest";
import { effectScope, nextTick, type EffectScope } from "vue";
import type { Reply } from "./api/client";
import { finishedOperations } from "./operations";
import { useQuery } from "./query";
import { rejectToken, saveToken, tokenRequired } from "./token";

/** A request that a test answers when it wants to. */
interface Sent {
  signal: AbortSignal;
  answer: (reply: Reply<string>) => Promise<void>;
}

let scope: EffectScope;
let sent: Sent[];

function send(signal: AbortSignal): Promise<Reply<string>> {
  return new Promise((resolve) => {
    sent.push({
      signal,
      answer: async (reply) => {
        resolve(reply);
        await new Promise((done) => setTimeout(done));
      },
    });
  });
}

function request(index: number): Sent {
  const found = sent[index];
  if (!found) {
    throw new Error(`Request ${index} has not been sent`);
  }
  return found;
}

function ok(data: string): Reply<string> {
  return { type: "ok", data, unsupported: false };
}

function start(options: Partial<Parameters<typeof useQuery<string>>[0]> = {}) {
  const query = scope.run(() => useQuery<string>({ send, ...options }));
  if (!query) {
    throw new Error("The scope has ended");
  }
  void query.load();
  return query;
}

beforeEach(() => {
  scope = effectScope();
  sent = [];
  sessionStorage.clear();
  tokenRequired.value = false;
});
afterEach(() => scope.stop());

test("shows the answer to the last request only", async () => {
  const query = start();
  void query.load();
  expect(request(0).signal.aborted).toBe(true);
  await request(1).answer(ok("new"));
  await request(0).answer({ type: "problem", problem: { reason: "network" } });
  expect(query.data.value).toBe("new");
  expect(query.problem.value).toBeUndefined();
  expect(query.loading.value).toBe(false);
});

test("a late answer does not end the loading", async () => {
  const query = start();
  void query.load();
  await request(0).answer(ok("old"));
  expect(query.data.value).toBeUndefined();
  expect(query.loading.value).toBe(true);
});

test("keeps the data after a failure", async () => {
  const query = start();
  await request(0).answer(ok("data"));
  void query.load();
  await request(1).answer({ type: "problem", problem: { reason: "timeout" } });
  expect(query.data.value).toBe("data");
  expect(query.problem.value?.reason).toBe("timeout");
  void query.load();
  await request(2).answer(ok("again"));
  expect(query.data.value).toBe("again");
  expect(query.problem.value).toBeUndefined();
});

test("is cancelled with its page", async () => {
  const query = start();
  scope.stop();
  expect(request(0).signal.aborted).toBe(true);
  await request(0).answer(ok("late"));
  expect(query.data.value).toBeUndefined();
  finishedOperations.value++;
  await nextTick();
  expect(sent).toHaveLength(1);
});

test("waits for a token, and is sent again with it", async () => {
  const query = start();
  rejectToken(undefined);
  await request(0).answer({ type: "unauthorized" });
  expect(query.loading.value).toBe(true);
  void query.load();
  expect(sent).toHaveLength(1);
  saveToken("new");
  await nextTick();
  expect(sent).toHaveLength(2);
  await request(1).answer(ok("data"));
  expect(query.data.value).toBe("data");
});

test("is sent again if only its token was too old", async () => {
  const query = start();
  saveToken("new");
  await request(0).answer({ type: "unauthorized" });
  expect(sent).toHaveLength(2);
  await request(1).answer(ok("data"));
  expect(query.data.value).toBe("data");
});

test("is repeated after an operation, even if it is still running", async () => {
  const query = start();
  finishedOperations.value++;
  // Immediately: until then, the outdated data could be acted on.
  expect(sent).toHaveLength(2);
  expect(query.loading.value).toBe(true);
  await request(0).answer(ok("before the operation"));
  await request(1).answer(ok("after it"));
  expect(query.data.value).toBe("after it");
});

test("ignores an answer that the page has dealt with", async () => {
  const query = start({ receive: (reply) => reply.type === "ok" });
  await request(0).answer({ type: "problem", problem: { reason: "refused" } });
  expect(query.problem.value).toBeUndefined();
  expect(query.loading.value).toBe(false);
});
