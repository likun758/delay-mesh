// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { expect, test } from "vitest";
import { exactTime, formatTime, parseTime } from "./time";

// vite.config.ts sets the time zone of all tests: New York, where the clock changes.

test("shows and reads times in the time zone of the browser", () => {
  expect(formatTime(1_798_610_400_123)).toBe("2026-12-30 01:00:00");
  expect(exactTime(1_798_610_400_123)).toBe("2026-12-30T06:00:00.123Z (1798610400123)");
  expect(parseTime("2026-12-30 01:00:00")).toBe(1_798_610_400_000);
  expect(parseTime("2026-07-01 00:00:00")).toBe(Date.UTC(2026, 6, 1, 4));
});

test.each([
  "",
  "2026-12-30",
  "2026-12-30T01:00:00",
  "2026-12-30 1:00:00",
  "2026-12-30 01:00:00 ",
  "2026-02-30 01:00:00",
  "2026-12-30 24:00:00",
  "2026-12-30 01:60:00",
  "0000-00-00 00:00:00",
])("does not accept %j", (text) => {
  expect(parseTime(text)).toBeUndefined();
});

test("does not turn an hour that the clock skips into another one", () => {
  expect(parseTime("2026-03-08 01:59:59")).toBeDefined();
  expect(parseTime("2026-03-08 02:30:00")).toBeUndefined();
  expect(parseTime("2026-03-08 03:00:00")).toBeDefined();
});
