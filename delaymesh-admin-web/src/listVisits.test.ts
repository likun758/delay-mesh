// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { beforeEach, expect, test } from "vitest";
import { leaveList, markVisit, returnToList } from "./listVisits";

beforeEach(() => {
  history.replaceState(null, "");
});

test("the same entry of the history keeps its mark and the rest of its state", () => {
  history.replaceState({ position: 3 }, "");
  const visit = markVisit();
  expect(markVisit()).toBe(visit);
  expect(history.state).toEqual({ position: 3, listVisit: visit });
});

test("leads back to the page of the same entry only, once", () => {
  const first = markVisit();
  history.replaceState(null, "");
  const second = markVisit();
  expect(second).not.toBe(first);

  leaveList(first, ["two", "three"]);
  expect(returnToList(first)).toEqual(["two", "three"]);
  expect(returnToList(first)).toEqual([]);

  leaveList(first, ["two"]);
  expect(returnToList(second)).toEqual([]);
  expect(returnToList(first)).toEqual([]);
});
