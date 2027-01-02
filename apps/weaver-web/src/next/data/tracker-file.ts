// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type {
  PeerTransport,
  TorrentEncryption,
} from "@/next/features/torrents/tracker-rules";
import type {
  LeafState,
  SeedingAction,
  SeedingMode,
  SeedTimeCounting,
} from "@/next/pages/settings/seeding";

/** A setting a tracker file gives a value for. */
export type TrackerFileSetting =
  | "DHT"
  | "WEBRTC"
  | "PEX"
  | "LSD"
  | "PEER_TCP"
  | "PEER_UTP"
  | "ENCRYPTION"
  | "PREFER_DOWNLOADING"
  | "PREFER_SEEDING"
  | "RATIO_GOAL"
  | "SEED_TIME_GOAL"
  | "INACTIVE_GOAL"
  | "GOAL_MODE"
  | "SEEDING_ACTION"
  | "SEED_TIME_COUNTING";

/** A value of one of those settings: while it is set, the field of its kind holds it. */
export interface TrackerFileValue {
  state: LeafState;
  enabled: boolean | null;
  encryption: TorrentEncryption | null;
  transport: PeerTransport | null;
  ratio: number | null;
  minutes: number | null;
  goalMode: SeedingMode | null;
  action: SeedingAction | null;
  counting: SeedTimeCounting | null;
}

/** One value a tracker file sets, as the rule holds it and as the import leaves it. */
export interface TrackerFileChange {
  setting: TrackerFileSetting;
  locked: boolean;
  oldValue: TrackerFileValue;
  newValue: TrackerFileValue;
}

/** What each setting is called, as the rule's editor labels it. */
export const TRACKER_FILE_SETTINGS: Record<TrackerFileSetting, string> = {
  DHT: "next.torrents.trackerRuleDht",
  PEX: "next.torrents.trackerRulePex",
  LSD: "next.torrents.trackerRuleLsd",
  WEBRTC: "next.torrents.webrtc",
  ENCRYPTION: "next.torrents.encryption",
  PEER_TCP: "next.torrents.peerTcp",
  PEER_UTP: "next.torrents.peerUtp",
  PREFER_DOWNLOADING: "next.torrents.preferDownloading",
  PREFER_SEEDING: "next.torrents.preferSeeding",
  RATIO_GOAL: "next.seeding.ratioGoal",
  SEED_TIME_GOAL: "next.seeding.seedTimeGoal",
  INACTIVE_GOAL: "next.seeding.inactiveGoal",
  GOAL_MODE: "next.seeding.mode",
  SEEDING_ACTION: "next.seeding.action",
  SEED_TIME_COUNTING: "next.seeding.seedTimeCounting",
};

const ENCRYPTION: Record<TorrentEncryption, string> = {
  ALLOWED: "next.torrents.encryptionAllowed",
  PREFERRED: "next.torrents.encryptionPreferred",
  REQUIRE: "next.torrents.encryptionAlways",
  DISABLED: "next.torrents.encryptionOff",
};

const TRANSPORT: Record<PeerTransport, string> = { TCP: "TCP", UTP: "uTP" };

const GOAL_MODE: Record<SeedingMode, string> = {
  ANY: "next.seeding.modeAny",
  ALL: "next.seeding.modeAll",
};

const ACTION: Record<SeedingAction, string> = {
  STOP: "next.seeding.actionStop",
  REMOVE: "next.seeding.actionRemove",
  REMOVE_WITH_DATA: "next.seeding.actionRemoveWithData",
  SUPER_SEED: "next.seeding.actionSuperSeed",
};

const COUNTING: Record<SeedTimeCounting, string> = {
  CUMULATIVE: "next.seeding.countingCumulative",
  CONSECUTIVE: "next.seeding.countingConsecutive",
};

/** A value as a change shows it: a dash while nothing is set, `duration` wording its minutes. */
export function trackerFileValueText(
  t: Translate,
  value: TrackerFileValue,
  duration: (minutes: number) => string,
): string {
  switch (value.state) {
    case "INHERIT":
      return "—";
    case "OFF":
      return t("next.common.off");
    case "SET":
      break;
  }
  if (value.enabled !== null)
    return t(value.enabled ? "next.common.on" : "next.common.off");
  if (value.encryption !== null) return t(ENCRYPTION[value.encryption]);
  if (value.transport !== null) return TRANSPORT[value.transport];
  if (value.ratio !== null) return String(value.ratio);
  if (value.minutes !== null) return duration(value.minutes);
  if (value.goalMode !== null) return t(GOAL_MODE[value.goalMode]);
  if (value.action !== null) return t(ACTION[value.action]);
  if (value.counting !== null) return t(COUNTING[value.counting]);
  return "—";
}
