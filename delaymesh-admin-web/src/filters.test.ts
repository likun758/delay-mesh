// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "vitest";
import type { LocationQuery } from "vue-router";
import {
  filtersOfForm,
  filtersOfQuery,
  formOfFilters,
  keyOfFilters,
  queryOfFilters,
  type FilterForm,
} from "./filters";

const TIME = 1_798_610_400_123;
const DAY = 24 * 3_600_000;
const EMPTY: FilterForm = formOfFilters({});

describe("the address", () => {
  test("contains only what has been entered", () => {
    expect(filtersOfQuery({})).toEqual({});
    expect(queryOfFilters(filtersOfQuery({ limit: "20", status: "", cursor: "x" }))).toEqual({});
  });

  test("leads to the same filters again", () => {
    const query = {
      from: String(TIME),
      to: String(TIME + 7 * DAY),
      status: "failed",
      sink_type: "http",
      business_tag: " a&b ",
      limit: "100",
    };
    expect(queryOfFilters(filtersOfQuery(query))).toEqual(query);
  });

  test.each<LocationQuery>([
    { from: "5" },
    { to: "5" },
    { from: "5", to: "5" },
    { from: "6", to: "5" },
    { from: "0", to: String(7 * DAY + 1) },
    { from: "-5", to: "5" },
    { from: "1e3", to: "2000" },
    { from: "999999999999998", to: "999999999999999" },
    { from: ["1", "2"], to: "5" },
    { status: "FAILED" },
    { status: ["failed", "pending"] },
    { limit: "21" },
    { limit: "050" },
  ])("ignores only what is wrong in %j", (wrong) => {
    expect(filtersOfQuery({ ...wrong, business_tag: "x" })).toEqual({ business_tag: "x" });
  });

  test("has the same key in every order", () => {
    const one = filtersOfQuery({ status: "failed", sink_type: "http" });
    const other = filtersOfQuery({ sink_type: "http", limit: "20", status: "failed" });
    expect(keyOfFilters(one)).toBe(keyOfFilters(other));
    expect(keyOfFilters(one)).not.toBe(keyOfFilters({}));
  });
});

describe("the input fields", () => {
  test("keep the milliseconds of a time that has not been changed", () => {
    const shown = { from: TIME, to: TIME + DAY };
    const form = formOfFilters(shown);
    expect(filtersOfForm(form, shown)).toEqual(shown);
    expect(filtersOfForm({ ...form, from: "2026-12-30 00:59:59" }, shown)).toEqual({
      from: TIME - 1123,
      to: TIME + DAY,
    });
  });

  test("ignore space around times and the sink type, but not in a tag", () => {
    const form = { ...EMPTY, from: "  ", sinkType: " http ", businessTag: " x" };
    expect(filtersOfForm(form, {})).toEqual({ sink_type: "http", business_tag: " x" });
  });

  test.each([
    ["2026-12-30 01:00:00", "", "incomplete"],
    ["", "2026-12-30 01:00:00", "incomplete"],
    ["yesterday", "today", "format"],
    ["2026-12-30 01:00:00", "2026-12-32 01:00:00", "format"],
    ["2026-12-30 01:00:00", "2026-12-30 01:00:00", "order"],
    ["2026-12-23 01:00:00", "2026-12-30 01:00:01", "span"],
  ])("from %j to %j: %s", (from, to, error) => {
    expect(filtersOfForm({ ...EMPTY, from, to }, {})).toBe(error);
  });

  test("accept seven days", () => {
    const form = { ...EMPTY, from: "2026-12-23 01:00:00", to: "2026-12-30 01:00:00" };
    expect(filtersOfForm(form, {})).toEqual({
      from: TIME - 123 - 7 * DAY,
      to: TIME - 123,
    });
  });
});
