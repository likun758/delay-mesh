// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { ref, shallowRef } from "vue";
import * as admin from "./api/admin";
import type { Problem, Reply } from "./api/client";
import { describeAnswer, text } from "./text";

/** Why there is no result of an operation. "unknown" means that it may have been executed. */
type Setback = "unknown" | "not-executed" | "conflict" | "not-found" | "error";
/** What has become of an operation. */
export type Outcome = Setback | "done" | "nothing-to-shrink";

export interface Result {
  outcome: Outcome;
  text: string;
  /** The code and the request, for whoever searches the logs. Empty if it has been executed. */
  details: string;
}

export interface MessageResult extends Result {
  messageId: string;
}

export interface Notice extends Result {
  /** One for each message, if there were several. */
  messages?: MessageResult[];
}

/** The operation that has not been answered yet. There is never more than one. */
export const runningOperation = ref<string>();
/** The result of the last operation, on whatever page it was started. */
export const notice = shallowRef<Notice>();
/** Changes with each answered operation, because what the page shows is outdated then. */
export const finishedOperations = ref(0);

export function closeNotice(): void {
  notice.value = undefined;
}

/** The meaning of a request that has not been answered with a result. */
function outcomeOf({ reason, status = 0, code }: Problem): Setback {
  if (reason !== "refused" || status >= 500) {
    return "unknown";
  }
  if (status === 409) {
    return "conflict";
  }
  return code === "MESSAGE_NOT_FOUND" ? "not-found" : "error";
}

/** The meaning of the error code of a single message. */
function outcomeOfCode(code: string | null): Setback {
  switch (code) {
    case "STORAGE_UNAVAILABLE":
    case "INTERNAL_ERROR":
      return "unknown";
    case "LEADER_UNAVAILABLE":
      return "not-executed";
    case "MESSAGE_STATE_CONFLICT":
      return "conflict";
    case "MESSAGE_NOT_FOUND":
      return "not-found";
    default:
      return "error";
  }
}

/**
 * Acts on a click, but not on the second one of a double click. The answer to the first one can
 * arrive in between, and move something else below the pointer. Keys count as single clicks.
 */
export function onSingleClick(event: MouseEvent, action: () => void): void {
  if (event.detail <= 1) {
    action();
  }
}

function result(outcome: Outcome, explanation: string, answer: Partial<Problem> = {}): Result {
  return { outcome, text: explanation, details: describeAnswer(answer) };
}

/**
 * Sends an operation, exactly once.
 *
 * @param subject what the operation is applied to, which the result has to name because it can
 *     appear on another page
 * @returns the result, or nothing if another operation is still running
 */
async function run<T>(
  description: string,
  subject: string,
  send: () => Promise<Reply<T>>,
  read: (data: T, requestId: string | undefined) => Notice,
): Promise<Notice | undefined> {
  if (runningOperation.value !== undefined) {
    return undefined;
  }
  runningOperation.value = description;
  notice.value = undefined;
  const reply = await send();
  let answer: Notice;
  if (reply.type === "ok") {
    answer = read(reply.data, reply.requestId);
  } else if (reply.type === "unauthorized") {
    answer = result("not-executed", text.outcome.unauthorized(subject));
  } else {
    const { problem } = reply;
    const outcome = outcomeOf(problem);
    let explanation = text.outcome[outcome](subject);
    // The text of the server for an unknown result may sound like a failure.
    if (problem.message && (outcome === "error" || outcome === "conflict")) {
      explanation += ` ${problem.message}`;
    }
    answer = result(outcome, explanation, problem);
  }
  runningOperation.value = undefined;
  notice.value = answer;
  finishedOperations.value++;
  return answer;
}

function messageResult(
  messageId: string,
  results: admin.RedeliverResult[],
  requestId: string | undefined,
): MessageResult {
  const answer = results.find((item) => item.message_id === messageId);
  if (answer?.result === "redelivered") {
    return { messageId, ...result("done", text.outcome.redelivered(messageId)) };
  }
  // Without a word about the message, nobody knows.
  const outcome = answer?.result === "rejected" ? outcomeOfCode(answer.error_code) : "unknown";
  const code = answer?.error_code ?? undefined;
  return { messageId, ...result(outcome, text.outcome[outcome](messageId), { code, requestId }) };
}

export function cancelMessage(id: string): Promise<Notice | undefined> {
  return run(
    text.running.cancel(id),
    id,
    () => admin.cancelMessage(id),
    () => result("done", text.outcome.cancelled(id)),
  );
}

export function redeliverMessage(id: string): Promise<Notice | undefined> {
  return run(
    text.running.redeliver(id),
    id,
    () => admin.redeliverMessages([id]),
    ({ results }, requestId) => messageResult(id, results, requestId),
  );
}

export function redeliverMessages(ids: string[]): Promise<Notice | undefined> {
  const subject = text.messages(ids.length);
  return run(
    text.running.redeliver(subject),
    subject,
    () => admin.redeliverMessages(ids),
    ({ results }, requestId) => ({
      ...result("done", text.outcome.answered(subject)),
      messages: ids.map((id) => messageResult(id, results, requestId)),
    }),
  );
}

export function shrinkTimeWheels(nodeCount: number): Promise<Notice | undefined> {
  return run(
    text.running.shrink,
    text.shrink.title,
    () => admin.shrinkTimeWheels(nodeCount),
    ({ tw_ids: ids }) =>
      ids.length === 0
        ? result("nothing-to-shrink", text.outcome.noSurplus)
        : result("done", text.outcome.retiring(ids.join(", "))),
  );
}
