// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { firstRunIds } from "@/next/testids";
import { EmptyState, Eyebrow } from "../../components/chrome";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { DnsSettings, type DnsView } from "../networking/DnsPage";
import { ErrorLine, StepBody } from "../FirstRunStepParts";
import { DnsProfiles } from "./DnsProfiles";
import { SavedList, SavedRow } from "./SavedList";

/** Sets up server lists and DNS profiles as Networking -> DNS does. */
export function NetworkDnsStep({
  onBack,
  onContinue,
}: {
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  return (
    <DnsProfiles>
      <DnsSettings>
        {(view) => (
          <StepBody
            title={t("next.dns.title")}
            footer={
              <>
                <SecondaryButton onClick={onBack} testId={firstRunIds.dnsBack}>
                  {t("next.firstRun.back")}
                </SecondaryButton>
                <PrimaryButton
                  onClick={onContinue}
                  className="ml-auto"
                  testId={firstRunIds.dnsContinue}
                >
                  {t("next.firstRun.continue")}
                </PrimaryButton>
              </>
            }
          >
            <DnsSections view={view} />
          </StepBody>
        )}
      </DnsSettings>
    </DnsProfiles>
  );
}

function DnsSections({
  view: { sections, readError, reread, message, failed },
}: {
  view: DnsView;
}) {
  const t = useTranslate();
  // Whatever is saved beyond the built-in profiles is shown at once.
  const held =
    sections?.some(({ rows }) => rows.some((row) => row.open)) ?? false;
  const [asked, setAsked] = useState(false);
  if (sections !== null && sections !== undefined && !held && !asked) {
    return (
      <div
        className="flex flex-col items-start gap-4"
        data-testid={firstRunIds.dnsIntro}
      >
        <p className="text-[14px] leading-[22px] text-wv-secondary">
          {t("next.firstRun.dns.intro")}
        </p>
        <SecondaryButton
          onClick={() => setAsked(true)}
          testId={firstRunIds.dnsConfigure}
        >
          {t("next.firstRun.dns.configure")}
        </SecondaryButton>
      </div>
    );
  }
  return (
    <>
      {sections?.map(({ id, title, add, rows }) => (
        <section
          key={id}
          className="flex flex-col items-start gap-3"
          data-testid={firstRunIds.dnsSection(id)}
        >
          <Eyebrow tone="rail">{title}</Eyebrow>
          {rows.length > 0 ? (
            <SavedList>
              {rows.map((row) => (
                <SavedRow
                  key={row.id}
                  name={row.name}
                  detail={row.detail}
                  onOpen={row.open ?? undefined}
                  testId={firstRunIds.dnsRow(id, row.id)}
                />
              ))}
            </SavedList>
          ) : null}
          <SecondaryButton
            icon="add"
            onClick={add.onClick}
            testId={firstRunIds.dnsAdd(id)}
          >
            {add.label}
          </SecondaryButton>
        </section>
      ))}
      {sections === null && !readError ? (
        <EmptyState loading title={t("next.common.loading")} />
      ) : null}
      {failed && message !== null ? <ErrorLine>{message}</ErrorLine> : null}
      {readError ? (
        <div className="flex flex-wrap items-center gap-3">
          <ErrorLine>{refusalMessage(t, readError)}</ErrorLine>
          <SecondaryButton
            icon="refresh"
            onClick={reread}
            testId={firstRunIds.dnsRetry}
          >
            {t("next.networking.retry")}
          </SecondaryButton>
        </div>
      ) : null}
    </>
  );
}
