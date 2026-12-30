// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import type { components } from "../generated/api";
import type { Filters } from "../filters";
import { call, client, hasFields, isObject, type Reply } from "./client";

type Schemas = components["schemas"];
export type Attempt = Schemas["Attempt"];
export type Cluster = Schemas["Cluster"];
export type Message = Schemas["Message"];
export type MessageDetail = Schemas["MessageDetail"];
export type MessageList = Schemas["MessageList"];
export type MessageStatus = Schemas["MessageStatus"];
export type RedeliverResponse = Schemas["RedeliverResponse"];
export type RedeliverResult = Schemas["RedeliverResult"];
export type ShrinkResponse = Schemas["ShrinkResponse"];
export type TimeWheelList = Schemas["TimeWheelList"];

/** Both are longer than the limits of the server itself. */
export const QUERY_TIMEOUT = 15_000;
export const OPERATION_TIMEOUT = 30_000;

/** The fields without which a page cannot show an item. */
function isMessage(value: unknown): boolean {
  return hasFields(value, {
    message_id: "string",
    status: "string",
    sink_type: "string",
    business_tag: "string?",
    created_at: "number",
    deliver_at: "number",
    next_attempt_at: "number",
    delivered_at: "number?",
    retry_count: "number",
    last_error: "string?",
  });
}

function isAttempt(value: unknown): boolean {
  return hasFields(value, {
    attempt: "number",
    started_at: "number?",
    finished_at: "number",
    result: "string",
    error_code: "string?",
    error_summary: "string?",
  });
}

function isTimeWheel(value: unknown): boolean {
  return hasFields(value, {
    tw_id: "string",
    leader: "string?",
    follower: "string?",
    status: "string",
    lifecycle: "string",
    pending: "number?",
    inflight: "number?",
  });
}

function isNode(value: unknown): boolean {
  return hasFields(value, {
    node_id: "string",
    host: "string",
    status: "string",
    started_at: "number",
    leaders: "number",
    followers: "number",
  });
}

const SNAPSHOT = { updated_at: "number", connected: "boolean" } as const;

export function listMessages(
  filters: Filters,
  cursor: string | undefined,
  signal: AbortSignal,
): Promise<Reply<MessageList>> {
  const query = cursor === undefined ? filters : { ...filters, cursor };
  return call({
    send: (options) => client.GET("/admin/v1/messages", { params: { query }, ...options }),
    accepts: (data): data is MessageList =>
      isObject(data) && Array.isArray(data.items) && data.items.every(isMessage),
    timeout: QUERY_TIMEOUT,
    signal,
  });
}

export function getMessage(id: string, signal: AbortSignal): Promise<Reply<MessageDetail>> {
  return call({
    send: (options) =>
      client.GET("/admin/v1/messages/{message_id}", {
        params: { path: { message_id: id } },
        ...options,
      }),
    accepts: (data): data is MessageDetail =>
      isObject(data) &&
      isMessage(data.message) &&
      Array.isArray(data.attempts) &&
      data.attempts.every(isAttempt),
    timeout: QUERY_TIMEOUT,
    signal,
  });
}

export function listTimeWheels(signal: AbortSignal): Promise<Reply<TimeWheelList>> {
  return call({
    send: (options) => client.GET("/admin/v1/timewheels", options),
    accepts: (data): data is TimeWheelList =>
      isObject(data) &&
      hasFields(data, SNAPSHOT) &&
      Array.isArray(data.items) &&
      data.items.every(isTimeWheel),
    timeout: QUERY_TIMEOUT,
    signal,
  });
}

export function getCluster(signal: AbortSignal): Promise<Reply<Cluster>> {
  return call({
    send: (options) => client.GET("/admin/v1/cluster", options),
    accepts: (data): data is Cluster =>
      isObject(data) &&
      hasFields(data, { ...SNAPSHOT, controller: "string?" }) &&
      Array.isArray(data.nodes) &&
      data.nodes.every(isNode),
    timeout: QUERY_TIMEOUT,
    signal,
  });
}

export function cancelMessage(id: string): Promise<Reply<Message>> {
  return call({
    send: (options) =>
      client.DELETE("/admin/v1/messages/{message_id}", {
        params: { path: { message_id: id } },
        ...options,
      }),
    accepts: (data): data is Message => isObject(data) && data.status === "cancelled",
    timeout: OPERATION_TIMEOUT,
  });
}

export function redeliverMessages(ids: string[]): Promise<Reply<RedeliverResponse>> {
  return call({
    send: (options) =>
      client.POST("/admin/v1/messages/redeliver", { body: { message_ids: ids }, ...options }),
    accepts: (data): data is RedeliverResponse =>
      isObject(data) && Array.isArray(data.results) && data.results.every(isObject),
    timeout: OPERATION_TIMEOUT,
  });
}

export function shrinkTimeWheels(nodeCount: number): Promise<Reply<ShrinkResponse>> {
  return call({
    send: (options) =>
      client.POST("/admin/v1/timewheels/shrink", { body: { node_count: nodeCount }, ...options }),
    accepts: (data): data is ShrinkResponse => isObject(data) && Array.isArray(data.tw_ids),
    timeout: OPERATION_TIMEOUT,
  });
}
