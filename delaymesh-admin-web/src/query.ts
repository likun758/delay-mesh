// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { onScopeDispose, ref, shallowRef, watch } from "vue";
import type { Problem, Reply } from "./api/client";
import { finishedOperations } from "./operations";
import { tokenRequired } from "./token";

interface QueryOptions<T> {
  send: (signal: AbortSignal) => Promise<Reply<T>>;
  /**
   * Repeats the query of the page after an operation, and once there is a new token. By default
   * this is `load`.
   */
  refresh?: () => void;
  /** Sees an answer before it is shown. The answer is ignored if this returns false. */
  receive?: (reply: Reply<T>) => boolean;
}

/**
 * The data of a page. Only the answer to the last request is shown, whatever arrives when. After a
 * failure the data before stays, so a component must only use this for the same query: with
 * another one it has to be created again.
 */
export function useQuery<T>({ send, refresh, receive }: QueryOptions<T>) {
  const data = shallowRef<T>();
  const unsupported = ref(false);
  const problem = shallowRef<Problem>();
  /** Also true while the query waits for a token. */
  const loading = ref(false);
  let current: AbortController | undefined;

  async function load(): Promise<void> {
    current?.abort();
    const own = new AbortController();
    current = own;
    loading.value = true;
    if (tokenRequired.value) {
      return;
    }
    const reply = await send(own.signal);
    if (current !== own) {
      return;
    }
    if (reply.type === "unauthorized") {
      // Without an input for the token, another one has been entered since the request was sent.
      if (!tokenRequired.value) {
        await load();
      }
      return;
    }
    loading.value = false;
    if (receive && !receive(reply)) {
      return;
    }
    if (reply.type === "ok") {
      data.value = reply.data;
      unsupported.value = reply.unsupported;
      problem.value = undefined;
    } else {
      problem.value = reply.problem;
    }
  }

  /** Forgets the data, because it is no longer true. */
  function clear(): void {
    data.value = undefined;
    problem.value = undefined;
  }

  const repeat = refresh ?? load;
  // At once, so that there is no moment in which the data before the operation can be acted on.
  watch(finishedOperations, () => repeat(), { flush: "sync" });
  watch(tokenRequired, (required) => {
    if (!required) {
      repeat();
    }
  });
  onScopeDispose(() => {
    current?.abort();
    current = undefined;
  });

  return { data, unsupported, problem, loading, load, clear };
}
