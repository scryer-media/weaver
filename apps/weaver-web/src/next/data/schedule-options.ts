// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { formatRate } from "./format.ts";

/** What a schedule rule does, as the server names it. */
export type ScheduleActionType =
  | "PAUSE"
  | "RESUME"
  | "PAUSE_ALL"
  | "PAUSE_CLASS"
  | "RESUME_CLASS"
  | "PAUSE_POST_PROCESSING"
  | "RESUME_POST_PROCESSING"
  | "PAUSE_WATCH_FOLDER_SCANNING"
  | "RESUME_WATCH_FOLDER_SCANNING"
  | "PAUSE_RSS"
  | "RESUME_RSS"
  | "SET_SERVER_ACTIVE"
  | "SET_QUOTA_METERING"
  | "PRUNE_HISTORY"
  | "SPEED_LIMIT"
  | "HARDWARE_PROFILE"
  | "BANDWIDTH_SPLIT";

/** A class of job a `PAUSE_CLASS` or `RESUME_CLASS` rule holds. */
export type ScheduleClass = "NZB" | "TORRENT";

/**
 * The picker's key for a rule: its action, and for a class's pause or resume
 * the class it holds, as `PAUSE_CLASS:TORRENT`.
 */
export type ScheduleActionKey =
  ScheduleActionType | `${ScheduleActionType}:${ScheduleClass}`;

/**
 * Every action a rule can take, in the order the action picker offers them:
 * the holds first, each pause beside its resume, then the settings a rule
 * switches, then pruning.
 */
export const SCHEDULE_ACTIONS = [
  { value: "PAUSE", label: "next.schedules.pause" },
  { value: "RESUME", label: "next.schedules.resume" },
  { value: "PAUSE_ALL", label: "next.schedules.pauseAll" },
  {
    value: "PAUSE_CLASS:TORRENT",
    label: "next.schedules.pauseTorrents",
    torrentOnly: true,
  },
  {
    value: "RESUME_CLASS:TORRENT",
    label: "next.schedules.resumeTorrents",
    torrentOnly: true,
  },
  { value: "PAUSE_POST_PROCESSING", label: "next.schedules.pausePost" },
  { value: "RESUME_POST_PROCESSING", label: "next.schedules.resumePost" },
  {
    value: "PAUSE_WATCH_FOLDER_SCANNING",
    label: "next.schedules.pauseWatchFolder",
  },
  {
    value: "RESUME_WATCH_FOLDER_SCANNING",
    label: "next.schedules.resumeWatchFolder",
  },
  { value: "PAUSE_RSS", label: "next.schedules.pauseRss", rssOnly: true },
  { value: "RESUME_RSS", label: "next.schedules.resumeRss", rssOnly: true },
  { value: "SPEED_LIMIT", label: "next.schedules.setLimit" },
  {
    value: "BANDWIDTH_SPLIT",
    label: "next.schedules.setSplit",
    torrentOnly: true,
  },
  { value: "HARDWARE_PROFILE", label: "next.schedules.setProfile" },
  { value: "SET_SERVER_ACTIVE", label: "next.schedules.serverActive" },
  { value: "PRUNE_HISTORY", label: "next.schedules.pruneHistory" },
  { value: "SET_QUOTA_METERING", label: "next.schedules.quotaMetering" },
] as const satisfies readonly {
  value: ScheduleActionKey;
  label: string;
  torrentOnly?: true;
  rssOnly?: true;
}[];

/** The picker's key for a rule. */
export function scheduleActionKey(rule: {
  actionType: ScheduleActionType;
  class?: ScheduleClass | null;
}): ScheduleActionKey {
  return rule.class ? `${rule.actionType}:${rule.class}` : rule.actionType;
}

/** The action and class a picker key stands for, as a rule's input takes them. */
export function scheduleActionOfKey(key: ScheduleActionKey): {
  actionType: ScheduleActionType;
  class: ScheduleClass | null;
} {
  const [actionType, held] = key.split(":") as [
    ScheduleActionType,
    ScheduleClass | undefined,
  ];
  return { actionType, class: held ?? null };
}

/** What the server has that some actions are there for. */
export interface ActionsFor {
  /** Torrent things show. */
  torrents: boolean;
  /** The server's build has RSS feeds. */
  rssFeeds: boolean;
}

/** Whether the server has what `actionType` (a picker key) acts on. */
export function scheduleActionShown(
  actionType: ScheduleActionKey,
  server: ActionsFor,
): boolean {
  const option = SCHEDULE_ACTIONS.find(({ value }) => value === actionType);
  return (
    option === undefined ||
    ((server.torrents || !("torrentOnly" in option)) &&
      (server.rssFeeds || !("rssOnly" in option)))
  );
}

/** A day of the week, as the server names it. */
export type Weekday = "MON" | "TUE" | "WED" | "THU" | "FRI" | "SAT" | "SUN";

/** The weekdays a rule may be narrowed to. Labels are translation keys. */
export const SCHEDULE_DAYS: readonly { key: Weekday; label: string }[] = [
  { key: "MON", label: "next.weekday.monShort" },
  { key: "TUE", label: "next.weekday.tueShort" },
  { key: "WED", label: "next.weekday.wedShort" },
  { key: "THU", label: "next.weekday.thuShort" },
  { key: "FRI", label: "next.weekday.friShort" },
  { key: "SAT", label: "next.weekday.satShort" },
  { key: "SUN", label: "next.weekday.sunShort" },
];

/** The days a rule runs on; none chosen, like all of them, is every day. */
export function scheduleDaysLabel(
  t: Translate,
  days: readonly Weekday[],
): string {
  if (days.length === 0 || days.length === SCHEDULE_DAYS.length) {
    return t("next.schedules.everyDay");
  }
  return SCHEDULE_DAYS.filter((day) => days.includes(day.key))
    .map((day) => t(day.label))
    .join(" ");
}

/** What one change of a speed rule applies to. */
export type SpeedTargetKind = "GLOBAL" | "EGRESS" | "SERVER";

/**
 * One target of a speed rule and the rates it sets. Null lifts the limit
 * there; 0 lets nothing through. Only the global target has an upload rate,
 * and a rule that sets the global target sets both of its directions.
 */
export interface ScheduleSpeedLimit {
  kind: SpeedTargetKind;
  /** The egress or provider; null for the global limit. */
  id: number | null;
  download: number | null;
  upload: number | null;
}

/**
 * What the form holds for a target the rule sets: per direction, the rate
 * typed in MB/s, or null for no limit. A target the rule leaves as it is has
 * no entry.
 */
export interface SpeedEntry {
  download: string | null;
  upload: string | null;
}

export interface ScheduleOptions {
  times: string[];
  everyHourAtMinute: number | null;
  serverId: number | null;
  serverActive: boolean | null;
  quotaMeteringEnabled: boolean | null;
  /** The egress a quota rule applies to; null for every egress. */
  quotaEgressId: number | null;
  pruneFailed: { deleteFiles: boolean } | null;
  pruneCompleted: { deleteFiles: boolean } | null;
  pruneCancelled: { deleteFiles: boolean } | null;
  speedLimits: ScheduleSpeedLimit[];
  /** Usenet's percentage a split rule puts in force; null lifts back to the stored split. */
  splitUsenetPct: number | null;
}

export interface ScheduleOptionsForm extends Omit<
  ScheduleOptions,
  "times" | "speedLimits" | "splitUsenetPct"
> {
  timesText: string;
  /** A split rule that lifts the scheduled split rather than setting one. */
  splitLift: boolean;
  /** The percentage a split rule sets, kept while Lift is on. */
  splitPct: number;
  /** What the rule sets on each target, keyed by {@link speedKey}. A target with no entry is left as it is. */
  speeds: Record<string, SpeedEntry>;
}

export interface ScheduleTargets {
  servers: { id: number; host: string }[];
  egressInterfaces: { id: number; name: string }[];
}

const MIB = 1024 * 1024;

/** The form's key for one speed target. */
export function speedKey(kind: SpeedTargetKind, id: number | null): string {
  return kind === "GLOBAL" ? "GLOBAL" : `${kind}:${id}`;
}

/** A stored rate as its field shows it: MB/s, to two places; null stays no limit. */
function rateText(bytesPerSec: number | null): string | null {
  return bytesPerSec === null
    ? null
    : String(Math.round((bytesPerSec / MIB) * 100) / 100);
}

/** Why a typed rate cannot be saved, as a translation key; null when it can. No limit always can. */
function rateProblem(text: string | null): string | null {
  if (text === null) return null;
  const trimmed = text.trim();
  const value = Number(trimmed);
  return trimmed !== "" && Number.isFinite(value) && value >= 0
    ? null
    : "next.schedules.speedInvalid";
}

/** Why a target's entry cannot be saved, as a translation key; null when it can. */
export function speedProblem(
  entry: SpeedEntry,
  kind: SpeedTargetKind,
): string | null {
  return (
    rateProblem(entry.download) ??
    (kind === "GLOBAL" ? rateProblem(entry.upload) : null)
  );
}

/** The target a form key names. */
export function speedTarget(key: string): {
  kind: SpeedTargetKind;
  id: number | null;
} {
  const [kind, id] = key.split(":") as [SpeedTargetKind, string | undefined];
  return { kind, id: id === undefined ? null : Number(id) };
}

/** A typed rate in bytes, or the stored one when the field only rounded it for display. */
function rateBytes(
  text: string | null,
  saved: number | null | undefined,
): number | null {
  if (text === null) return null;
  return saved !== undefined &&
    saved !== null &&
    rateText(saved) === String(Number(text.trim()))
    ? saved
    : Math.round(Number(text.trim()) * MIB);
}

/**
 * The changes a speed form makes, global first, then each egress, then each
 * provider. A target with no entry is left out. A rate the field only rounded
 * for display goes back exactly as it was stored.
 */
export function speedLimitsInput(
  speeds: Record<string, SpeedEntry>,
  stored: readonly ScheduleSpeedLimit[] = [],
): ScheduleSpeedLimit[] {
  const order = (kind: SpeedTargetKind) =>
    kind === "GLOBAL" ? 0 : kind === "EGRESS" ? 1 : 2;
  return Object.entries(speeds)
    .map(([key, entry]) => ({ target: speedTarget(key), entry }))
    .filter(({ target, entry }) => speedProblem(entry, target.kind) === null)
    .map(({ target, entry }): ScheduleSpeedLimit => {
      const saved = stored.find(
        (limit) => limit.kind === target.kind && limit.id === target.id,
      );
      return {
        ...target,
        download: rateBytes(entry.download, saved?.download),
        upload:
          target.kind === "GLOBAL"
            ? rateBytes(entry.upload, saved?.upload)
            : null,
      };
    })
    .sort(
      (left, right) =>
        order(left.kind) - order(right.kind) ||
        (left.id ?? 0) - (right.id ?? 0),
    );
}

/** A speed rule in the table's words: "Global ↓ 5 MB/s ↑ unlimited, wan 2 MB/s", with "unlimited" for a lifted limit. */
export function speedLimitsLabel(
  t: Translate,
  limits: readonly ScheduleSpeedLimit[],
  targets?: ScheduleTargets,
): string {
  return limits
    .map((limit) => {
      const name =
        limit.kind === "GLOBAL"
          ? t("next.schedules.speedGlobal")
          : limit.kind === "EGRESS"
            ? (targets?.egressInterfaces.find(
                (egress) => egress.id === limit.id,
              )?.name ?? `${t("next.schedules.egress")} #${limit.id}`)
            : (targets?.servers.find((server) => server.id === limit.id)
                ?.host ?? `${t("next.schedules.server")} #${limit.id}`);
      const rate = (bytes: number | null) =>
        bytes !== null ? formatRate(bytes) : t("next.schedules.unlimited");
      return limit.kind === "GLOBAL"
        ? `${name} ↓ ${rate(limit.download)} ↑ ${rate(limit.upload)}`
        : `${name} ${rate(limit.download)}`;
    })
    .join(", ");
}

export function scheduleActionDetails(
  t: Translate,
  schedule: ScheduleOptions & { actionType: ScheduleActionType },
  targets?: ScheduleTargets,
): string | null {
  const state = (enabled: boolean | null) =>
    t(enabled ? "next.common.on" : "next.common.off");
  switch (schedule.actionType) {
    case "SET_SERVER_ACTIVE": {
      const server = targets?.servers.find(
        (entry) => entry.id === schedule.serverId,
      );
      return `${t("next.schedules.serverActive")}: ${server?.host ?? `${t("next.schedules.server")} #${schedule.serverId}`} (${state(schedule.serverActive)})`;
    }
    case "SET_QUOTA_METERING": {
      const egress =
        schedule.quotaEgressId === null
          ? null
          : (targets?.egressInterfaces.find(
              (entry) => entry.id === schedule.quotaEgressId,
            )?.name ??
            `${t("next.schedules.egress")} #${schedule.quotaEgressId}`);
      const action = t(
        schedule.quotaMeteringEnabled
          ? "next.schedules.quotaCountOn"
          : "next.schedules.quotaCountOff",
      );
      return egress ? `${action}: ${egress}` : action;
    }
    case "SPEED_LIMIT":
      return schedule.speedLimits.length > 0
        ? speedLimitsLabel(t, schedule.speedLimits, targets)
        : t("next.schedules.speedNothing");
    case "BANDWIDTH_SPLIT":
      return schedule.splitUsenetPct === null
        ? t("next.schedules.splitLifted")
        : t("next.schedules.splitTo", {
            usenet: schedule.splitUsenetPct,
            torrent: 100 - schedule.splitUsenetPct,
          });
    case "PRUNE_HISTORY": {
      const choices = (
        ["pruneFailed", "pruneCompleted", "pruneCancelled"] as const
      )
        .filter((key) => schedule[key] !== null)
        .map(
          (key) =>
            `${t(`next.schedules.${key}`)} (${t("next.schedules.deleteFiles")}: ${state(schedule[key]!.deleteFiles)})`,
        );
      return `${t("next.schedules.pruneHistory")}: ${choices.join(", ")}`;
    }
    default:
      return null;
  }
}

export const NEW_SCHEDULE_OPTIONS: ScheduleOptionsForm = {
  timesText: "",
  everyHourAtMinute: null,
  serverId: null,
  serverActive: true,
  quotaMeteringEnabled: true,
  quotaEgressId: null,
  pruneFailed: null,
  pruneCompleted: null,
  pruneCancelled: null,
  speeds: {},
  splitLift: false,
  splitPct: 50,
};

/** Only pruning runs once each time rather than holding until the next rule. */
export const isOneShot = (action: ScheduleActionKey) =>
  action === "PRUNE_HISTORY";

export function optionsFromSchedule(
  schedule: ScheduleOptions & { actionType: ScheduleActionType },
): ScheduleOptionsForm {
  const { times, speedLimits, splitUsenetPct, actionType, ...rest } = schedule;
  return {
    ...rest,
    splitLift: actionType === "BANDWIDTH_SPLIT" && splitUsenetPct === null,
    splitPct: splitUsenetPct ?? 50,
    timesText: (times ?? []).join(", "),
    serverActive: schedule.serverActive ?? true,
    quotaMeteringEnabled: schedule.quotaMeteringEnabled ?? true,
    speeds: Object.fromEntries(
      (speedLimits ?? []).map((limit) => [
        speedKey(limit.kind, limit.id),
        {
          download: rateText(limit.download),
          upload: limit.kind === "GLOBAL" ? rateText(limit.upload) : null,
        },
      ]),
    ),
  };
}

export function optionsInput(
  form: ScheduleOptionsForm,
  action: ScheduleActionKey,
  stored: readonly ScheduleSpeedLimit[] = [],
) {
  const hourly = isOneShot(action) ? form.everyHourAtMinute : null;
  // A speed rule takes the one time of day.
  const listed = hourly === null && action !== "SPEED_LIMIT";
  return {
    times: listed
      ? form.timesText
          .split(",")
          .map((time) => time.trim())
          .filter(Boolean)
      : [],
    everyHourAtMinute: hourly,
    serverId: action === "SET_SERVER_ACTIVE" ? form.serverId : null,
    serverActive: action === "SET_SERVER_ACTIVE" ? form.serverActive : null,
    quotaMeteringEnabled:
      action === "SET_QUOTA_METERING" ? form.quotaMeteringEnabled : null,
    quotaEgressId: action === "SET_QUOTA_METERING" ? form.quotaEgressId : null,
    pruneFailed: action === "PRUNE_HISTORY" ? form.pruneFailed : null,
    pruneCompleted: action === "PRUNE_HISTORY" ? form.pruneCompleted : null,
    pruneCancelled: action === "PRUNE_HISTORY" ? form.pruneCancelled : null,
    speedLimits:
      action === "SPEED_LIMIT" ? speedLimitsInput(form.speeds, stored) : null,
    splitUsenetPct:
      action === "BANDWIDTH_SPLIT" && !form.splitLift ? form.splitPct : null,
  };
}

export function scheduleTimeLabel(
  schedule: ScheduleOptions & { time: string },
): string {
  return schedule.everyHourAtMinute !== null &&
    schedule.everyHourAtMinute !== undefined
    ? `*:${String(schedule.everyHourAtMinute).padStart(2, "0")}`
    : schedule.times?.length
      ? schedule.times.join(", ")
      : schedule.time;
}
