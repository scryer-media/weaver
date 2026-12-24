// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useId, useRef, useState, type ReactNode } from "react";
import { useMutation } from "urql";
import {
  APPLY_CLIENT_CONFIG_MUTATION,
  PREVIEW_CLIENT_CONFIG_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import { refusalKey } from "@/lib/refusal";
import { cn } from "@/lib/utils";
import { firstRunIds } from "@/next/testids";
import { Eyebrow, StateChip } from "../components/chrome";
import {
  CheckBox,
  PrimaryButton,
  SecondaryButton,
} from "../components/controls";
import {
  clientConfigInput,
  clientOffered,
  configRefusal,
  folderKindLabelKey,
  folderStateLabelKey,
  IMPORT_SECTIONS,
  importRefusalText,
  offeredFiles,
  readConfigFile,
  scheduleActionLabelKey,
  scheduleDetail,
  scheduleLines,
  scheduleStateMark,
  scriptStateLabelKey,
  sectionHasItems,
  sectionLabelKey,
  sectionOffered,
  sectionSelectable,
  selectedSections,
  skipReasonLabelKey,
  torrentSettingLabelKey,
  torrentSettingValue,
  withOutcomes,
  type ClientConfigInput,
  type ClientConfigPreview,
  type HeldFile,
  type HeldImport,
  type ImportScriptState,
  type ImportSection,
  type ScheduleLine,
  type SectionOutcome,
} from "../data/client-import";
import type { Interests } from "../data/first-run-steps";
import { formatCount, formatRate } from "../data/format";
import { scheduleDaysLabel } from "../data/schedule-options";
import { ErrorLine, FormField, StepBody } from "./FirstRunStepParts";
import {
  needsPasswordCheck,
  usePasswordCheck,
  type CheckedOutcome,
} from "./PasswordCheckDialog";

type ImportWork = "preview" | "apply";

interface ClientImportControl {
  held: HeldImport | null;
  /** The request on its way, if any. Nothing else starts until it ends. */
  working: ImportWork | null;
  error: string | null;
  pickConfig: (file: File) => Promise<void>;
  pickCategories: (file: File) => Promise<void>;
  refresh: () => Promise<void>;
  apply: (sections: ImportSection[]) => Promise<void>;
  toggle: (section: ImportSection, checked: boolean) => void;
  /** Asks for the password when an apply needs it checked; the step draws it. */
  passwordCheck: ReactNode;
}

/** Reads and applies the upload the setup holds, for each step that shows a part of it. */
export function useClientImport(
  held: HeldImport | null,
  onHeld: (held: HeldImport | null) => void,
  interests: Interests,
): ClientImportControl {
  const t = useTranslate();
  const [, previewConfig] = useMutation<
    { previewClientConfig: ClientConfigPreview },
    { input: ClientConfigInput }
  >(PREVIEW_CLIENT_CONFIG_MUTATION);
  const [, applyConfig] = useMutation<
    { applyClientConfig: { sections: SectionOutcome[] } },
    { input: ClientConfigInput; sections: ImportSection[] }
  >(APPLY_CLIENT_CONFIG_MUTATION);
  const [working, setWorking] = useState<ImportWork | null>(null);
  const [error, setError] = useState<string | null>(null);

  const { run, dialog } = usePasswordCheck();

  const read = async (file: File): Promise<HeldFile | null> => {
    const result = await readConfigFile(file);
    switch (result.kind) {
      case "read":
        return result.file;
      case "refused":
        setError(t(refusalKey(result.code)));
        return null;
      case "unreadable":
        setError(t("next.proxies.configUnreadable"));
        return null;
    }
  };

  const preview = async (
    input: ClientConfigInput,
  ): Promise<ClientConfigPreview | null> => {
    const result = await previewConfig({ input });
    if (result.error) {
      setError(configRefusal(t, result.error));
    }
    return result.data?.previewClientConfig ?? null;
  };

  const send = async (sections: ImportSection[]): Promise<CheckedOutcome> => {
    if (held === null) {
      return "done";
    }
    setWorking("apply");
    setError(null);
    const input = clientConfigInput(
      held.config,
      held.categories,
      held.preview.client,
    );
    const result = await applyConfig({ input, sections });
    if (result.error) {
      setError(configRefusal(t, result.error));
    }
    const outcomes = result.data?.applyClientConfig.sections;
    if (outcomes) {
      // Read again: what was saved is marked so, and a script may be found
      // in a directory that was only now set.
      const found = await preview(input);
      onHeld(
        withOutcomes({ ...held, preview: found ?? held.preview }, outcomes),
      );
    }
    setWorking(null);
    return needsPasswordCheck(result.error) ? "password" : "done";
  };

  return {
    held,
    working,
    error,
    passwordCheck: dialog,
    pickConfig: async (picked) => {
      setWorking("preview");
      setError(null);
      const config = await read(picked);
      const found =
        config === null ? null : await preview(clientConfigInput(config, null));
      const offered = found !== null && clientOffered(found.client, interests);
      if (found !== null && !offered) {
        setError(t(refusalKey("CLIENT_CONFIG_WRONG_CLIENT")));
      }
      onHeld(
        config === null || found === null || !offered
          ? null
          : {
              config,
              categories: null,
              preview: found,
              unchecked: [],
              outcomes: [],
            },
      );
      setWorking(null);
    },
    pickCategories: async (picked) => {
      if (held === null) {
        return;
      }
      setWorking("preview");
      setError(null);
      const categories = await read(picked);
      const found =
        categories === null
          ? null
          : await preview(clientConfigInput(held.config, categories));
      if (found !== null) {
        onHeld({ ...held, categories, preview: found });
      }
      setWorking(null);
    },
    refresh: async () => {
      if (held === null) {
        return;
      }
      setWorking("preview");
      setError(null);
      const found = await preview(
        clientConfigInput(held.config, held.categories, held.preview.client),
      );
      if (found !== null) {
        onHeld({ ...held, preview: found });
      }
      setWorking(null);
    },
    apply: (sections) => run(() => send(sections)),
    toggle: (section, checked) => {
      if (held === null) {
        return;
      }
      const rest = held.unchecked.filter((entry) => entry !== section);
      onHeld({ ...held, unchecked: checked ? rest : [...rest, section] });
    },
  };
}

/* ------------------------------------------------------------- import step */

/** Takes another client's config file and applies the parts of it that are checked. */
export function ImportStep({
  held,
  onHeld,
  interests,
  onBack,
  onContinue,
}: {
  held: HeldImport | null;
  onHeld: (held: HeldImport | null) => void;
  interests: Interests;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const control = useClientImport(held, onHeld, interests);
  const files = offeredFiles(interests);
  const busy = control.working !== null;
  const sections = held === null ? [] : selectedSections(held, interests);

  return (
    <StepBody
      title={t("next.firstRun.import.title")}
      footer={
        <>
          <SecondaryButton
            onClick={onBack}
            disabled={busy}
            testId={firstRunIds.importBack}
          >
            {t("next.firstRun.back")}
          </SecondaryButton>
          <SecondaryButton
            onClick={() => {
              onHeld(null);
              onContinue();
            }}
            disabled={busy}
            className="ml-auto"
            testId={firstRunIds.importSkip}
          >
            {t("next.firstRun.skip")}
          </SecondaryButton>
          <PrimaryButton
            onClick={onContinue}
            disabled={busy}
            testId={firstRunIds.importContinue}
          >
            {t("next.firstRun.continue")}
          </PrimaryButton>
        </>
      }
    >
      <ConfigDrop
        label={files.names.join(", ")}
        accept={files.accept}
        picked={held?.config.name ?? null}
        disabled={busy}
        onPick={(file) => void control.pickConfig(file)}
        testId={firstRunIds.importFile}
        inputTestId={firstRunIds.importFileInput}
      />
      {held?.preview.client === "QBITTORRENT" ? (
        <ConfigDrop
          label="categories.json"
          accept=".json,application/json"
          picked={held.categories?.name ?? null}
          disabled={busy}
          onPick={(file) => void control.pickCategories(file)}
          testId={firstRunIds.importCategories}
          inputTestId={firstRunIds.importCategoriesInput}
        />
      ) : null}
      {control.working === "preview" ? (
        <div role="status" className="flex items-center gap-3">
          <LoadingMark className="h-5" />
        </div>
      ) : null}
      {held === null ? null : (
        <>
          <ul className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
            {IMPORT_SECTIONS.filter(
              (section) =>
                sectionOffered(section, interests) &&
                sectionHasItems(held.preview, section),
            ).map((section) => (
              <SectionRow
                key={section}
                section={section}
                held={held}
                busy={busy}
                onToggle={(checked) => control.toggle(section, checked)}
              />
            ))}
          </ul>
          {held.preview.skipped.length > 0 ? (
            <div className="flex flex-col gap-2">
              <Eyebrow tone="rail">
                {t("next.scriptRuns.status.skipped")}
              </Eyebrow>
              <dl className="flex flex-col gap-1 text-[12px]">
                {held.preview.skipped.map(({ reason, count }) => (
                  <ValueLine key={reason} label={t(skipReasonLabelKey(reason))}>
                    {formatCount(count)}
                  </ValueLine>
                ))}
              </dl>
            </div>
          ) : null}
          <SecondaryButton
            onClick={() => void control.apply(sections)}
            disabled={busy || sections.length === 0}
            className="self-end"
            testId={firstRunIds.importApply}
          >
            {control.working === "apply"
              ? t("next.firstRun.saving")
              : t("next.firstRun.import.title")}
          </SecondaryButton>
        </>
      )}
      {control.error ? <ErrorLine>{control.error}</ErrorLine> : null}
      {control.passwordCheck}
    </StepBody>
  );
}

function ConfigDrop({
  label,
  accept,
  picked,
  disabled,
  onPick,
  testId,
  inputTestId,
}: {
  /** The file names it takes. */
  label: string;
  accept: string;
  picked: string | null;
  disabled: boolean;
  onPick: (file: File) => void;
  testId: string;
  inputTestId: string;
}) {
  const t = useTranslate();
  const pickedId = useId();
  const fileRef = useRef<HTMLInputElement>(null);
  const [dragging, setDragging] = useState(false);

  return (
    <FormField label={label}>
      <input
        ref={fileRef}
        type="file"
        accept={accept}
        disabled={disabled}
        aria-label={label}
        data-testid={inputTestId}
        className="hidden"
        onChange={(event) => {
          const file = event.target.files?.[0];
          // Cleared so the same file, corrected, can be chosen again.
          event.target.value = "";
          if (file) {
            onPick(file);
          }
        }}
      />
      <button
        type="button"
        data-testid={testId}
        disabled={disabled}
        // The file picked is described, not named, so the target keeps one name.
        aria-label={`${label}: ${t("next.proxies.wgDropZone")}`}
        aria-describedby={picked === null ? undefined : pickedId}
        onClick={() => fileRef.current?.click()}
        onDragOver={(event) => {
          event.preventDefault();
          setDragging(!disabled);
        }}
        onDragLeave={() => setDragging(false)}
        onDrop={(event) => {
          event.preventDefault();
          setDragging(false);
          const file = event.dataTransfer.files[0];
          if (file && !disabled) {
            onPick(file);
          }
        }}
        className={cn(
          "flex h-[88px] flex-none cursor-pointer flex-col items-center justify-center gap-2 border border-dashed px-4 text-center text-[13px] disabled:cursor-default wv-touch:rounded-wv-card",
          dragging
            ? "border-wv-accent bg-wv-selected text-wv-strong"
            : "border-wv-control bg-wv-input text-wv-muted hover:border-wv-control-hover-strong",
        )}
      >
        <span className="font-medium text-wv-fg">
          {t("next.proxies.wgDropZone")}
        </span>
        {picked === null ? null : (
          <span
            id={pickedId}
            className="max-w-full truncate font-wv-mono text-[11px] text-wv-faint"
          >
            {picked}
          </span>
        )}
      </button>
    </FormField>
  );
}

function SectionRow({
  section,
  held,
  busy,
  onToggle,
}: {
  section: ImportSection;
  held: HeldImport;
  busy: boolean;
  onToggle: (checked: boolean) => void;
}) {
  const t = useTranslate();
  const label = t(sectionLabelKey(section));
  const selectable = sectionSelectable(held.preview, section);
  const outcome = held.outcomes.find((entry) => entry.section === section);

  return (
    <li
      data-testid={firstRunIds.importSection(section)}
      className="flex flex-col gap-2 border-b border-wv-hairline px-3 py-2.5 last:border-b-0"
    >
      <div className="flex items-center gap-3">
        {section === "SCRIPTS" ? null : (
          <CheckBox
            checked={selectable && !held.unchecked.includes(section)}
            onChange={onToggle}
            label={label}
            disabled={busy || !selectable}
            testId={firstRunIds.importSelect(section)}
          />
        )}
        <span className="min-w-0 text-[13px] font-medium text-wv-fg">
          {label}
        </span>
      </div>
      <SectionItems section={section} preview={held.preview} />
      {outcome ? <OutcomeLines outcome={outcome} /> : null}
    </li>
  );
}

function SectionItems({
  section,
  preview,
}: {
  section: ImportSection;
  preview: ClientConfigPreview;
}): ReactNode {
  const t = useTranslate();
  switch (section) {
    case "SERVERS":
      return (
        <ItemList>
          {preview.servers.map((server, index) => (
            <Item
              key={index}
              name={`${server.host}:${server.port}`}
              saved={server.alreadySaved}
            />
          ))}
        </ItemList>
      );
    case "FOLDERS":
      return (
        <dl className="flex flex-col gap-1 text-[12px]">
          {preview.folders.map((folder, index) => {
            const mark = folderStateLabelKey(folder.state);
            return (
              <ValueLine key={index} label={t(folderKindLabelKey(folder.kind))}>
                <span className="min-w-0 break-all">{folder.path}</span>
                {mark === null ? null : (
                  <StateChip label={t(mark)} tone="bad" />
                )}
              </ValueLine>
            );
          })}
        </dl>
      );
    case "CATEGORIES":
      return (
        <ItemList>
          {preview.categories.map((category, index) => (
            <Item
              key={index}
              name={category.name}
              saved={category.alreadySaved}
            />
          ))}
        </ItemList>
      );
    case "LIMITS": {
      const { downloadBytesPerSecond, uploadBytesPerSecond } = preview.limits;
      return (
        <dl className="flex flex-col gap-1 text-[12px]">
          {downloadBytesPerSecond === null ? null : (
            <ValueLine label={t("next.speedLimit.ceiling")}>
              {formatRate(downloadBytesPerSecond)}
            </ValueLine>
          )}
          {uploadBytesPerSecond === null ? null : (
            <ValueLine label={t("next.speedLimit.upload")}>
              {formatRate(uploadBytesPerSecond)}
            </ValueLine>
          )}
        </dl>
      );
    }
    case "SCHEDULES":
      return (
        <ul className="flex flex-col gap-1.5">
          {scheduleLines(preview.schedules).map((line, index) => (
            <ScheduleItem key={index} line={line} />
          ))}
        </ul>
      );
    case "SCRIPTS":
      return (
        <ItemList>
          {preview.scripts.map((script) => (
            <Item key={script.fileName} name={script.fileName} saved={false} />
          ))}
        </ItemList>
      );
    case "TORRENT_SETTINGS":
      return (
        <dl className="flex flex-col gap-1 text-[12px]">
          {preview.torrentSettings.map(({ setting, value }) => (
            <ValueLine key={setting} label={t(torrentSettingLabelKey(setting))}>
              <span className="min-w-0 break-all">
                {torrentSettingValue(t, setting, value)}
              </span>
            </ValueLine>
          ))}
        </dl>
      );
  }
}

function ItemList({ children }: { children: ReactNode }) {
  return <ul className="flex flex-wrap gap-x-4 gap-y-1.5">{children}</ul>;
}

function Item({ name, saved }: { name: string; saved: boolean }) {
  const t = useTranslate();
  return (
    <li className="flex min-w-0 items-center gap-2 font-wv-mono text-[12px] text-wv-muted">
      <span className="min-w-0 break-all">{name}</span>
      {saved ? (
        <StateChip label={t("next.firstRun.import.alreadyAdded")} tone="ok" />
      ) : null}
    </li>
  );
}

function ScheduleItem({
  line: { schedule, everyHourAt },
}: {
  line: ScheduleLine;
}) {
  const t = useTranslate();
  const mark = scheduleStateMark(schedule.state);
  const parts = [
    scheduleDaysLabel(t, schedule.days),
    everyHourAt === null
      ? schedule.time
      : t("next.firstRun.import.schedule.everyHour", { minute: everyHourAt }),
    t(scheduleActionLabelKey(schedule.action)),
    scheduleDetail(t, schedule),
    schedule.enabled ? null : t("next.networking.state.disabled"),
  ].filter((part) => part !== null);
  return (
    <li className="flex min-w-0 items-center gap-2 font-wv-mono text-[12px] text-wv-muted">
      <span className="min-w-0 break-words">{parts.join(" · ")}</span>
      {mark === null ? null : (
        <StateChip label={t(mark.labelKey)} tone={mark.tone} />
      )}
    </li>
  );
}

function ValueLine({
  label,
  children,
}: {
  label: string;
  children: ReactNode;
}) {
  return (
    <div className="flex items-center gap-3">
      <dt className="flex-none text-wv-muted">{label}</dt>
      <dd className="ml-auto flex min-w-0 items-center gap-2 font-wv-mono text-wv-fg">
        {children}
      </dd>
    </div>
  );
}

/** What an apply came to for one section, and why each refused item was. */
function OutcomeLines({ outcome }: { outcome: SectionOutcome }) {
  const t = useTranslate();
  const others = [
    {
      label: t("next.firstRun.import.alreadyAdded"),
      count: outcome.alreadySaved,
    },
    { label: t("next.torrent.unpackRefused"), count: outcome.refused.length },
  ].filter(({ count }) => count > 0);

  return (
    <div
      role="status"
      data-testid={firstRunIds.importOutcome(outcome.section)}
      className="flex flex-col gap-1 text-[12px] text-wv-fg"
    >
      <span>
        {[
          { label: t("next.rules.result.APPLIED"), count: outcome.applied },
          ...others,
        ]
          .map(({ label, count }) => `${label} ${formatCount(count)}`)
          .join(" · ")}
      </span>
      {outcome.refused.map(({ name, code }, index) => (
        <span key={index} className="break-words text-wv-error-text">
          {`${name}: ${importRefusalText(t, code)}`}
        </span>
      ))}
    </div>
  );
}

/* -------------------------------------------------------- imported scripts */

function scriptTone(state: ImportScriptState): "ok" | "bad" {
  switch (state) {
    case "FOUND":
    case "ALREADY_ADDED":
      return "ok";
    case "MISSING":
      return "bad";
  }
}

/** The scripts the held upload names, and whether each is in the scripts directory. */
export function ImportedScripts({
  control,
  disabled,
}: {
  control: ClientImportControl;
  disabled: boolean;
}) {
  const t = useTranslate();
  const { held, working, error } = control;
  if (held === null || held.preview.scripts.length === 0) {
    return null;
  }
  const scripts = held.preview.scripts;
  const outcome = held.outcomes.find((entry) => entry.section === "SCRIPTS");
  const blocked = disabled || working !== null;

  return (
    <div className="flex flex-col gap-3">
      <ul className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
        {scripts.map((script) => (
          <li
            key={script.fileName}
            data-testid={firstRunIds.importedScript(script.fileName)}
            className="flex items-center gap-3 border-b border-wv-hairline px-3 py-2.5 last:border-b-0"
          >
            <span className="min-w-0 flex-1 truncate font-wv-mono text-[12px] text-wv-fg">
              {script.fileName}
            </span>
            <StateChip
              label={t(scriptStateLabelKey(script.state))}
              tone={scriptTone(script.state)}
            />
          </li>
        ))}
      </ul>
      {outcome && outcome.refused.length > 0 ? (
        <OutcomeLines outcome={outcome} />
      ) : null}
      {error ? <ErrorLine>{error}</ErrorLine> : null}
      <div className="flex flex-wrap justify-end gap-3">
        <SecondaryButton
          icon="refresh"
          onClick={() => void control.refresh()}
          disabled={blocked}
          testId={firstRunIds.scriptsRefresh}
        >
          {t("action.refresh")}
        </SecondaryButton>
        <SecondaryButton
          icon="add"
          onClick={() => void control.apply(["SCRIPTS"])}
          disabled={
            blocked || !scripts.some((script) => script.state === "FOUND")
          }
          testId={firstRunIds.scriptsAdd}
        >
          {t("next.firstRun.import.addScripts")}
        </SecondaryButton>
      </div>
    </div>
  );
}
