// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { firstRunIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { StepBody } from "../FirstRunStepParts";

/** Asks whether the steps behind it are walked now or left for the settings. */
export function GateStep({
  gate,
  title,
  onBack,
  onNow,
  onSkip,
}: {
  gate: "network" | "trackers";
  title: string;
  onBack: () => void;
  onNow: () => void;
  onSkip: () => void;
}) {
  const t = useTranslate();
  return (
    <StepBody
      title={title}
      footer={
        <>
          <SecondaryButton onClick={onBack} testId={firstRunIds.gateBack(gate)}>
            {t("next.firstRun.back")}
          </SecondaryButton>
          <SecondaryButton
            onClick={onSkip}
            className="ml-auto"
            testId={firstRunIds.gateSkip(gate)}
          >
            {t("next.firstRun.skip")}
          </SecondaryButton>
          <PrimaryButton onClick={onNow} testId={firstRunIds.gateNow(gate)}>
            {t("next.firstRun.gate.now")}
          </PrimaryButton>
        </>
      }
    >
      <p className="text-[13px] leading-[1.55] text-wv-muted">
        {t("next.firstRun.gate.body")}
      </p>
    </StepBody>
  );
}
