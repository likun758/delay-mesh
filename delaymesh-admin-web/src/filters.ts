// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import type { LocationQuery } from "vue-router";
import type { MessageStatus } from "./api/admin";
import { formatTime, parseTime } from "./time";

/** What a list of messages is limited to. The server decides about everything that is missing. */
export interface Filters {
  from?: number;
  to?: number;
  status?: MessageStatus;
  sink_type?: string;
  business_tag?: string;
  limit?: number;
}

/** The content of the input fields. */
export interface FilterForm {
  from: string;
  to: string;
  status: MessageStatus | "";
  sinkType: string;
  businessTag: string;
  limit: number;
}

export type RangeError = "format" | "incomplete" | "order" | "span";

export const STATUSES: readonly MessageStatus[] = [
  "pending",
  "delivering",
  "delivered",
  "failed",
  "cancelled",
];
export const LIMITS: readonly number[] = [20, 50, 100];
/** What the server uses without the parameter. */
const DEFAULT_LIMIT = 20;
const LONGEST_SPAN = 7 * 24 * 3_600_000;
/** The input fields have four digits for the year. */
const LATEST_TIME = Date.UTC(9999, 0);

function checkRange(from: number, to: number): RangeError | undefined {
  if (from >= to) {
    return "order";
  }
  return to - from > LONGEST_SPAN ? "span" : undefined;
}

/** Reads the parameters of the address. Those that are not valid are ignored. */
export function filtersOfQuery(query: LocationQuery): Filters {
  const text = (name: string): string | undefined => {
    const value = query[name];
    return typeof value === "string" && value !== "" ? value : undefined;
  };
  const time = (name: string): number | undefined => {
    const value = text(name) ?? "";
    return /^\d{1,15}$/.test(value) && Number(value) < LATEST_TIME ? Number(value) : undefined;
  };

  const filters: Filters = {};
  const from = time("from");
  const to = time("to");
  if (from !== undefined && to !== undefined && !checkRange(from, to)) {
    filters.from = from;
    filters.to = to;
  }
  const status = STATUSES.find((value) => value === text("status"));
  if (status) {
    filters.status = status;
  }
  const sinkType = text("sink_type");
  if (sinkType) {
    filters.sink_type = sinkType;
  }
  const businessTag = text("business_tag");
  if (businessTag) {
    filters.business_tag = businessTag;
  }
  const limit = LIMITS.find((value) => String(value) === text("limit"));
  if (limit && limit !== DEFAULT_LIMIT) {
    filters.limit = limit;
  }
  return filters;
}

/** The parameters of the address, always in the same order. */
export function queryOfFilters(filters: Filters): Record<string, string> {
  const { from, to, status, sink_type, business_tag, limit } = filters;
  return Object.fromEntries(
    Object.entries({ from, to, status, sink_type, business_tag, limit })
      .filter(([, value]) => value !== undefined)
      .map(([name, value]) => [name, String(value)]),
  );
}

/** The same text for the same filters. */
export function keyOfFilters(filters: Filters): string {
  return JSON.stringify(queryOfFilters(filters));
}

export function formOfFilters(filters: Filters): FilterForm {
  return {
    from: filters.from === undefined ? "" : formatTime(filters.from),
    to: filters.to === undefined ? "" : formatTime(filters.to),
    status: filters.status ?? "",
    sinkType: filters.sink_type ?? "",
    businessTag: filters.business_tag ?? "",
    limit: filters.limit ?? DEFAULT_LIMIT,
  };
}

/** Reads a time, whose milliseconds only `before` contains if it is still the same. */
function timeOfField(field: string, before: number | undefined): number | undefined {
  const text = field.trim();
  return before !== undefined && text === formatTime(before) ? before : parseTime(text);
}

/**
 * Reads the input fields.
 *
 * @param shown the filters that the fields have been filled with. A time that has not been changed
 *     since keeps its milliseconds, which the field does not show.
 */
export function filtersOfForm(form: FilterForm, shown: Filters): Filters | RangeError {
  const filters: Filters = {};
  const hasFrom = form.from.trim() !== "";
  const hasTo = form.to.trim() !== "";
  if (hasFrom !== hasTo) {
    return "incomplete";
  }
  if (hasFrom) {
    const from = timeOfField(form.from, shown.from);
    const to = timeOfField(form.to, shown.to);
    if (from === undefined || to === undefined) {
      return "format";
    }
    const error = checkRange(from, to);
    if (error) {
      return error;
    }
    filters.from = from;
    filters.to = to;
  }
  if (form.status) {
    filters.status = form.status;
  }
  const sinkType = form.sinkType.trim();
  if (sinkType) {
    filters.sink_type = sinkType;
  }
  // Space is a part of a tag.
  if (form.businessTag) {
    filters.business_tag = form.businessTag;
  }
  if (form.limit !== DEFAULT_LIMIT) {
    filters.limit = form.limit;
  }
  return filters;
}
