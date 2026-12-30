// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import createClient, { type Middleware } from "openapi-fetch";
import type { components, paths } from "../generated/api";
import { readToken, rejectToken } from "../token";

declare global {
  interface Window {
    /** Set by config.js, which whoever deploys the console can change or leave out. */
    DELAYMESH_CONFIG?: { apiBaseUrl?: string };
  }
}

/** Why there is no usable answer. */
export interface Problem {
  /** Only "refused" is an answer of DelayMesh itself. */
  reason: "refused" | "unreadable" | "timeout" | "network";
  status?: number;
  code?: string;
  message?: string;
  requestId?: string;
}

export type Reply<T> =
  | { type: "ok"; data: T; requestId?: string; unsupported: boolean }
  | { type: "unauthorized" }
  | { type: "problem"; problem: Problem };

/** What each request needs in addition to its parameters. */
type CallOptions = {
  headers: Record<string, string>;
  signal: AbortSignal;
  middleware: Middleware[];
};

interface Call<T> {
  send: (options: CallOptions) => Promise<{ data?: unknown; error?: unknown; response: Response }>;
  /** Whether the content is what the console needs. A proxy can answer with anything. */
  accepts: (data: unknown) => data is T;
  /** In milliseconds, until the answer has been read completely. */
  timeout: number;
  signal?: AbortSignal;
}

export const client = createClient<paths>({
  baseUrl: (window.DELAYMESH_CONFIG?.apiBaseUrl ?? "").replace(/\/+$/, ""),
  cache: "no-store",
  // The token is only meant for the configured address, and nothing may be sent twice.
  redirect: "error",
});

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

type Kind = "string" | "number" | "boolean";

/** Whether the value has all of these fields. Those with a question mark can be null. */
export function hasFields(value: unknown, fields: Record<string, Kind | `${Kind}?`>): boolean {
  return (
    isObject(value) &&
    Object.entries(fields).every(([name, kind]) =>
      kind.endsWith("?") && value[name] === null
        ? true
        : typeof value[name] === kind.replace("?", ""),
    )
  );
}

function isErrorResponse(value: unknown): value is components["schemas"]["ErrorResponse"] {
  return isObject(value) && typeof value.code === "string" && typeof value.message === "string";
}

/** Sends a request once and explains what has become of it. Does not throw. */
export async function call<T>({ send, accepts, timeout, signal }: Call<T>): Promise<Reply<T>> {
  const token = readToken();
  const limit = new AbortController();
  const timer = setTimeout(() => limit.abort(), timeout);
  const received: { status?: number; requestId?: string } = {};
  // Remembers the beginning of an answer whose content cannot be read.
  const receive: Middleware = {
    onResponse({ response }) {
      received.status = response.status;
      received.requestId = response.headers.get("X-Request-Id") ?? undefined;
    },
  };
  const unauthorized = (): Reply<T> => {
    rejectToken(token);
    return { type: "unauthorized" };
  };

  try {
    const { data, error, response } = await send({
      headers: token ? { Authorization: `Bearer ${token}` } : {},
      signal: signal ? AbortSignal.any([signal, limit.signal]) : limit.signal,
      middleware: [receive],
    });
    if (response.status === 401) {
      return unauthorized();
    }
    if (response.ok && accepts(data)) {
      const unsupported = response.headers.has("X-DelayMesh-Unsupported");
      return { type: "ok", data, unsupported, ...received };
    }
    if (!response.ok && isErrorResponse(error)) {
      const { code, message } = error;
      return { type: "problem", problem: { reason: "refused", code, message, ...received } };
    }
    return { type: "problem", problem: { reason: "unreadable", ...received } };
  } catch (error) {
    if (received.status === 401) {
      return unauthorized();
    }
    let reason: Problem["reason"] = error instanceof SyntaxError ? "unreadable" : "network";
    if (limit.signal.aborted) {
      reason = "timeout";
    }
    return { type: "problem", problem: { reason, ...received } };
  } finally {
    clearTimeout(timer);
  }
}
