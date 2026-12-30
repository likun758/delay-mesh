// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import type { components } from "../generated/api";
import type { Filters } from "../filters";
import { call, client, isObject, type Reply } from "./client";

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

export function listMessages(
  filters: Filters,
  cursor: string | undefined,
  signal: AbortSignal,
): Promise<Reply<MessageList>> {
  const query = cursor === undefined ? filters : { ...filters, cursor };
  return call({
    send: (options) => client.GET("/admin/v1/messages", { params: { query }, ...options }),
    accepts: (data): data is MessageList => isObject(data) && Array.isArray(data.items),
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
      isObject(data) && isObject(data.message) && Array.isArray(data.attempts),
    timeout: QUERY_TIMEOUT,
    signal,
  });
}

export function listTimeWheels(signal: AbortSignal): Promise<Reply<TimeWheelList>> {
  return call({
    send: (options) => client.GET("/admin/v1/timewheels", options),
    accepts: (data): data is TimeWheelList => isObject(data) && Array.isArray(data.items),
    timeout: QUERY_TIMEOUT,
    signal,
  });
}

export function getCluster(signal: AbortSignal): Promise<Reply<Cluster>> {
  return call({
    send: (options) => client.GET("/admin/v1/cluster", options),
    accepts: (data): data is Cluster => isObject(data) && Array.isArray(data.nodes),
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
