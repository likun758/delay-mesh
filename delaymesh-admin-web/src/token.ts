// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { ref } from "vue";

const KEY = "delaymesh.admin.token";

/** Whether the administrator has to enter a token before anything else can be sent. */
export const tokenRequired = ref(false);

/** Returns the token in the text without the space around it, or nothing if it cannot be one. */
export function parseToken(text: string): string | undefined {
  const token = text.trim();
  return /^[\x21-\x7e]+$/.test(token) ? token : undefined;
}

export function readToken(): string | undefined {
  return parseToken(sessionStorage.getItem(KEY) ?? "");
}

export function saveToken(token: string): void {
  sessionStorage.setItem(KEY, token);
  tokenRequired.value = false;
}

/**
 * The server has refused a request with this token, or without one. That says nothing about a
 * token which has been entered in the meantime.
 */
export function rejectToken(used: string | undefined): void {
  if (readToken() === used) {
    sessionStorage.removeItem(KEY);
    tokenRequired.value = true;
  }
}
