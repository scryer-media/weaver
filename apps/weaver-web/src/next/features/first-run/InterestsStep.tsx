// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useMutation } from "urql";
import { SAVE_FIRST_RUN_TORRENTS_MUTATION } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { firstRunIds } from "@/next/testids";
import { PrimaryButton } from "../../components/controls";
import { Icon } from "../../components/icons";
import type { Interests } from "../../data/first-run-steps";
import { ErrorLine, StepBody } from "../FirstRunStepParts";

/** What the operator means to download with. Only torrents have a setting to save. */
export function InterestsStep({
  interests,
  onInterests,
  onContinue,
}: {
  interests: Interests;
  onInterests: (interests: Interests) => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const [{ fetching: saving }, saveTorrents] = useMutation<
    unknown,
    { enabled: boolean }
  >(SAVE_FIRST_RUN_TORRENTS_MUTATION);
  const [error, setError] = useState<string | null>(null);

  const save = async () => {
    setError(null);
    const result = await saveTorrents({ enabled: interests.torrents });
    if (result.error) {
      setError(result.error.graphQLErrors[0]?.message ?? result.error.message);
      return;
    }
    onContinue();
  };

  return (
    <StepBody
      title={t("next.firstRun.interests.title")}
      footer={
        <PrimaryButton
          onClick={() => void save()}
          disabled={saving || !(interests.usenet || interests.torrents)}
          className="ml-auto"
          testId={firstRunIds.interestsContinue}
        >
          {saving ? t("next.firstRun.saving") : t("next.firstRun.continue")}
        </PrimaryButton>
      }
    >
      <div className="grid grid-cols-2 gap-3">
        <InterestToggle
          label={t("next.protocol.usenet")}
          pressed={interests.usenet}
          disabled={saving}
          onChange={(usenet) => onInterests({ ...interests, usenet })}
          testId={firstRunIds.interest("usenet")}
        />
        <InterestToggle
          label={t("next.settings.panel.torrents")}
          pressed={interests.torrents}
          disabled={saving}
          onChange={(torrents) => onInterests({ ...interests, torrents })}
          testId={firstRunIds.interest("torrents")}
        />
      </div>
      {error ? <ErrorLine>{error}</ErrorLine> : null}
    </StepBody>
  );
}

function InterestToggle({
  label,
  pressed,
  disabled,
  onChange,
  testId,
}: {
  label: string;
  pressed: boolean;
  disabled: boolean;
  onChange: (pressed: boolean) => void;
  testId: string;
}) {
  return (
    <button
      type="button"
      aria-pressed={pressed}
      disabled={disabled}
      onClick={() => onChange(!pressed)}
      data-testid={testId}
      className={cn(
        "flex h-[120px] min-w-0 cursor-pointer flex-col items-center justify-center gap-3 border px-3 font-wv-title text-[17px] font-semibold disabled:cursor-default wv-touch:rounded-wv-card",
        pressed
          ? "border-wv-accent bg-wv-selected text-wv-strong"
          : "border-wv-control bg-wv-input text-wv-muted hover:border-wv-control-hover-strong",
      )}
    >
      <Icon
        name="ticked"
        size={20}
        className={cn("flex-none", pressed ? "text-wv-accent" : "invisible")}
      />
      <span className="max-w-full truncate">{label}</span>
    </button>
  );
}
