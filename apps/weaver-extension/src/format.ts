// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Numbers as the pages show them. */

export function rateText(bytesPerSecond: number): string {
  const units = ["B/s", "KB/s", "MB/s", "GB/s"];
  let value = bytesPerSecond;
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000;
    unit += 1;
  }
  const digits = unit === 0 || value >= 100 ? 0 : 1;
  return `${value.toFixed(digits)} ${units[unit] ?? ""}`;
}

/** The time of day `at`, with its date when that is not `now`'s. */
export function timeText(at: number, now: number, language: string): string {
  const when = new Date(at);
  const today = when.toDateString() === new Date(now).toDateString();
  return new Intl.DateTimeFormat(
    language,
    today ? { timeStyle: "short" } : { dateStyle: "short", timeStyle: "short" },
  ).format(when);
}

/** A whole number of minutes, or of hours. */
export function spanText(seconds: number, language: string): string {
  const hours = seconds / 3600;
  const [value, unit] = Number.isInteger(hours)
    ? [hours, "hour"]
    : [Math.round(seconds / 60), "minute"];
  return new Intl.NumberFormat(language, {
    style: "unit",
    unit,
    unitDisplay: "long",
  }).format(value);
}
