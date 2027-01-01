// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Client-side mirror of the server's in-application upgrade types.
 *
 * Field names are the camelCase form graphql-turbo emits, so a selection set
 * can be assigned to these types directly.
 */
export type ApplicationUpgradeRunStatus = "RUNNING" | "COMPLETED" | "FAILED";

export type ApplicationUpgradePhase =
  | "CHECKING"
  | "DOWNLOADING"
  | "VERIFYING"
  | "STAGING"
  | "APPLYING"
  | "AWAITING_ELEVATION"
  | "RESTARTING"
  | "REBOOT_REQUIRED";

/** What each phase is called on screen. */
export const UPGRADE_PHASE_LABELS = {
  CHECKING: "applicationUpgrade.phase.checking",
  DOWNLOADING: "applicationUpgrade.phase.downloading",
  VERIFYING: "applicationUpgrade.phase.verifying",
  STAGING: "applicationUpgrade.phase.staging",
  APPLYING: "applicationUpgrade.phase.applying",
  AWAITING_ELEVATION: "applicationUpgrade.phase.awaiting_elevation",
  RESTARTING: "applicationUpgrade.phase.restarting",
  REBOOT_REQUIRED: "applicationUpgrade.phase.reboot_required",
} as const satisfies Record<ApplicationUpgradePhase, string>;

export type ApplicationUpgradeEligibility =
  | "DISABLED_BY_OPERATOR"
  | "MANAGED_BY_DOCKER"
  | "MANAGED_BY_HOMEBREW"
  | "WINDOWS_SUPERVISED"
  | "MANAGED_BY_WINGET"
  | "ELIGIBLE"
  | "UNSUPPORTED_LAYOUT"
  | "INSTALL_DIR_NOT_WRITABLE"
  | "APP_BUNDLE_TRANSLOCATED"
  | "APP_BUNDLE_READ_ONLY_VOLUME"
  | "APP_BUNDLE_NOT_TRAY_SUPERVISED";

/** What each refusal to upgrade in the app is called on screen. */
export const UPGRADE_ELIGIBILITY_LABELS: Record<
  ApplicationUpgradeEligibility,
  string
> = {
  DISABLED_BY_OPERATOR: "applicationUpgrade.eligibility.disabled_by_operator",
  MANAGED_BY_DOCKER: "applicationUpgrade.eligibility.managed_by_docker",
  MANAGED_BY_HOMEBREW: "applicationUpgrade.eligibility.managed_by_homebrew",
  WINDOWS_SUPERVISED: "applicationUpgrade.eligibility.windows_supervised",
  MANAGED_BY_WINGET: "applicationUpgrade.eligibility.managed_by_winget",
  ELIGIBLE: "applicationUpgrade.eligibility.eligible",
  UNSUPPORTED_LAYOUT: "applicationUpgrade.eligibility.unsupported_layout",
  INSTALL_DIR_NOT_WRITABLE:
    "applicationUpgrade.eligibility.install_dir_not_writable",
  APP_BUNDLE_TRANSLOCATED:
    "applicationUpgrade.eligibility.app_bundle_translocated",
  APP_BUNDLE_READ_ONLY_VOLUME:
    "applicationUpgrade.eligibility.app_bundle_read_only_volume",
  APP_BUNDLE_NOT_TRAY_SUPERVISED:
    "applicationUpgrade.eligibility.app_bundle_not_tray_supervised",
};

/** Why an attempt failed; `error` words an `OTHER`. */
export type ApplicationUpgradeFailure =
  | "RELEASE_HOST_UNAVAILABLE"
  | "UNEXPECTED_BOOT"
  | "REBOOT_DID_NOT_INSTALL"
  | "REBOOT_WAIT_EXPIRED"
  | "OTHER";

export interface ApplicationUpgradeRun {
  runId: string;
  status: ApplicationUpgradeRunStatus;
  phase: ApplicationUpgradePhase | null;
  downloadedBytes: number;
  totalBytes: number;
  targetVersion: string;
  targetTag: string;
  fromVersion: string;
  error: string | null;
  failure: ApplicationUpgradeFailure | null;
  startedAtEpochMs: number;
  completedAtEpochMs: number | null;
}

/** How this installation was put in place, as the server names it. */
export type ApplicationInstallationKind =
  | "PORTABLE"
  | "DIRECT_MSI"
  | "MACOS_APP_BUNDLE"
  | "DOCKER"
  | "HOMEBREW"
  | "WINGET"
  | "WINDOWS_SUPERVISED"
  | "DISABLED"
  | "UNSUPPORTED";

/** Who upgrades this installation. */
export type ApplicationUpgradeOwner = "IN_APP" | "OPERATOR";

export interface ApplicationUpgradeStatus {
  currentVersion: string;
  updateVersion: string | null;
  updateTag: string | null;
  updateAvailable: boolean;
  installationKind: ApplicationInstallationKind;
  managementOwner: ApplicationUpgradeOwner;
  eligible: boolean;
  eligibilityReason: ApplicationUpgradeEligibility;
  activeRun: ApplicationUpgradeRun | null;
  latestRun: ApplicationUpgradeRun | null;
}

/**
 * The release this installation may install, or `undefined`.
 *
 * Deliberately stricter than `updateAvailable`: the Install button sends the
 * tag and version back to the server, so both have to be present, the
 * installation has to be one the server manages itself, and no run may already
 * be in flight. A status missing any of that renders the plain state instead of
 * a button that would only be refused.
 */
export function installableUpgrade(
  status: ApplicationUpgradeStatus | undefined,
): { version: string; tag: string } | undefined {
  if (!status?.updateAvailable || !status.eligible || status.activeRun) {
    return undefined;
  }
  const version = status.updateVersion;
  const tag = status.updateTag;
  if (!version || !tag) {
    return undefined;
  }
  return { version, tag };
}

/** Temporary release-host failures have a retry message; other failures keep their details. */
export function upgradeFailureKey(
  failure: ApplicationUpgradeFailure | null,
): "applicationUpgrade.githubUnavailable" | "applicationUpgrade.failed" {
  switch (failure) {
    case "RELEASE_HOST_UNAVAILABLE":
      return "applicationUpgrade.githubUnavailable";
    case "UNEXPECTED_BOOT":
    case "REBOOT_DID_NOT_INSTALL":
    case "REBOOT_WAIT_EXPIRED":
    case "OTHER":
    case null:
      return "applicationUpgrade.failed";
  }
}

/** How far the download has got, or `undefined` while no size is known yet. */
export function downloadPercent(
  run: ApplicationUpgradeRun,
): number | undefined {
  if (run.totalBytes <= 0) {
    return undefined;
  }
  return Math.min(
    100,
    Math.round((run.downloadedBytes / run.totalBytes) * 100),
  );
}

/**
 * Whether a release notice should send the operator to the in-app installer
 * rather than the GitHub release page: this installation upgrades itself, and
 * there is a release to install or an install already under way.
 */
export function upgradesInApp(
  status: ApplicationUpgradeStatus | undefined,
): boolean {
  return Boolean(
    status?.eligible && (status.updateAvailable || status.activeRun),
  );
}
