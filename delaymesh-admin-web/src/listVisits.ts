// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Remembers the page of the list from which a message has been opened, only in memory. An entry of
 * the browser history is marked, so that only going back to this very entry leads to that page.
 */
let left: { visit: string; cursors: string[] } | undefined;

/** Marks the present entry of the history as a list, and returns its mark. */
export function markVisit(): string {
  const state: unknown = history.state;
  const visit = visitOf(state) ?? Math.random().toString(36).slice(2);
  history.replaceState({ ...history.state, listVisit: visit }, "");
  return visit;
}

function visitOf(state: unknown): string | undefined {
  return typeof state === "object" &&
    state !== null &&
    "listVisit" in state &&
    typeof state.listVisit === "string"
    ? state.listVisit
    : undefined;
}

export function leaveList(visit: string, cursors: string[]): void {
  left = { visit, cursors };
}

/** Returns the cursors that led to the page before it was left, once. */
export function returnToList(visit: string): string[] {
  const cursors = left?.visit === visit ? left.cursors : [];
  left = undefined;
  return cursors;
}
