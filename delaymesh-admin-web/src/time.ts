// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

function pad(value: number, length = 2): string {
  return String(value).padStart(length, "0");
}

/** The time in the time zone of the browser, as YYYY-MM-DD HH:mm:ss. */
export function formatTime(millis: number): string {
  const time = new Date(millis);
  const date = [pad(time.getFullYear(), 4), pad(time.getMonth() + 1), pad(time.getDate())];
  const clock = [pad(time.getHours()), pad(time.getMinutes()), pad(time.getSeconds())];
  return `${date.join("-")} ${clock.join(":")}`;
}

/** The exact time for the tooltip, independent of the time zone. */
export function exactTime(millis: number): string {
  return `${new Date(millis).toISOString()} (${millis})`;
}

/** The inverse of formatTime. Returns nothing for another format and for times that do not exist. */
export function parseTime(text: string): number | undefined {
  const parts = /^(\d{4})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)$/.exec(text)?.slice(1).map(Number);
  if (!parts) {
    return undefined;
  }
  const [year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0] = parts;
  const millis = new Date(year, month - 1, day, hour, minute, second).getTime();
  // Date accepts February 30, and hours that a change of the clock skips, as other times.
  return formatTime(millis) === text ? millis : undefined;
}
