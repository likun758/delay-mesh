// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { beforeEach, expect, test } from "vitest";
import { parseToken, readToken, rejectToken, saveToken, tokenRequired } from "./token";

beforeEach(() => {
  sessionStorage.clear();
  tokenRequired.value = false;
});

test("a token consists of visible ASCII characters", () => {
  expect(parseToken(" abc~! \n")).toBe("abc~!");
  for (const wrong of ["", "  ", "a b", "a\tb", "ä", "汉字", "a\u007f"]) {
    expect(parseToken(wrong)).toBeUndefined();
  }
});

test("asks for a token when the present one is refused, and forgets it", () => {
  saveToken("old");
  rejectToken("old");
  expect(readToken()).toBeUndefined();
  expect(sessionStorage).toHaveLength(0);
  expect(tokenRequired.value).toBe(true);
  saveToken("new");
  expect(tokenRequired.value).toBe(false);
});

test("asks for a token when a request without one is refused", () => {
  rejectToken(undefined);
  expect(tokenRequired.value).toBe(true);
});

test("keeps a token that is newer than the refused one", () => {
  saveToken("new");
  rejectToken("old");
  rejectToken(undefined);
  expect(readToken()).toBe("new");
  expect(tokenRequired.value).toBe(false);
});
