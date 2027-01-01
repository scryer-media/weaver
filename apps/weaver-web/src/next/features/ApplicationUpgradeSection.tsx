// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useApplicationUpgrade,
  RunProgress,
} from "@/next/features/updates/use-application-upgrade";
import {
  UPGRADE_ELIGIBILITY_LABELS,
  upgradeFailureKey,
} from "@/next/features/updates/application-upgrade";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate } from "@/lib/context/translate-context";
import { SectionGroup } from "../components/section-group";
import { PrimaryButton } from "../components/controls";
import { knownLabel } from "../i18n/labels";

/** The in-application upgrade on the System Info page, drawn in the page's rows. */
export function ApplicationUpgradeSection() {
  const t = useTranslate();
  const { status, installable, run, install, starting, startError } =
    useApplicationUpgrade();
  // The Android app's package is updated by the store or by hand: Weaver
  // never upgrades itself there.
  if (!status || androidApp() !== null) {
    return null;
  }

  const row = "border-b border-wv-hairline px-4 sm:px-6 py-[11px] text-[13px]";
  return (
    <SectionGroup label={t("applicationUpgrade.title")}>
      <div
        className={`${row} flex flex-wrap items-center gap-x-6 gap-y-2 text-wv-muted`}
      >
        <span className="min-w-0 flex-[1_1_260px]">
          {status.updateAvailable && status.updateVersion
            ? t("applicationUpgrade.available", {
                version: status.updateVersion,
              })
            : t("applicationUpgrade.upToDate", {
                version: status.currentVersion,
              })}
        </span>
        {installable ? (
          <PrimaryButton
            icon="update"
            disabled={starting}
            onClick={() => void install()}
          >
            {t("applicationUpgrade.install", { version: installable.version })}
          </PrimaryButton>
        ) : null}
      </div>

      {status.updateAvailable && !status.eligible ? (
        <div className={`${row} text-wv-muted`}>
          {t("applicationUpgrade.notEligible", {
            reason: knownLabel(
              t,
              UPGRADE_ELIGIBILITY_LABELS,
              status.eligibilityReason,
            ),
          })}
        </div>
      ) : null}

      {status.activeRun ? (
        <RunProgress
          run={status.activeRun}
          className={`${row} text-wv-muted`}
        />
      ) : null}

      {!status.activeRun && run?.status === "FAILED" ? (
        <div role="alert" className={`${row} text-wv-error`}>
          {t(upgradeFailureKey(run.failure), {
            version: run.targetVersion,
            error: run.error ?? "",
          })}
        </div>
      ) : null}

      {!status.activeRun && run?.status === "COMPLETED" ? (
        <div className={`${row} text-wv-muted`}>
          {t("applicationUpgrade.completed", { version: run.targetVersion })}
        </div>
      ) : null}

      {startError ? (
        <div role="alert" className={`${row} text-wv-error`}>
          {startError}
        </div>
      ) : null}
    </SectionGroup>
  );
}
