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
  configRefusal,
  folderLines,
  folderKindLabelKey,
  folderStateLabelKey,
  heldAfterPick,
  IMPORT_SECTIONS,
  importRefusalText,
  offeredFiles,
  pathMapProblemKey,
  readConfigFile,
  samePairs,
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
  shownSlots,
  skipReasonLabelKey,
  slotToReread,
  takeConfig,
  torrentSettingLabelKey,
  torrentSettingValue,
  withOutcomes,
  type ClientConfigInput,
  type ClientConfigPreview,
  type HeldFile,
  type HeldImport,
  type HeldImports,
  type ImportFolderState,
  type ImportScriptState,
  type ImportSection,
  type ImportSlot,
  type ScheduleLine,
  type SectionOutcome,
} from "../data/client-import";
import type { Interests } from "../data/first-run-steps";
import { formatCount, formatRate } from "../data/format";
import { scheduleDaysLabel } from "../data/schedule-options";
import { sentPairs, type PathPair } from "../data/torrent-import";
import { ErrorLine, FormField, StepBody } from "./FirstRunStepParts";
import {
  needsPasswordCheck,
  usePasswordCheck,
  type CheckedOutcome,
} from "./PasswordCheckDialog";
import { PathMap, usePathStyle, type MapRow } from "./TorrentImport";

type ImportWork = "preview" | "map" | "apply";

/** One slot's upload, as `useClientImports` puts the two together. */
interface SlotImport extends Omit<ClientImportControl, "apply"> {
  /** Calls `onSaved` once what was sent has been answered. */
  apply: (
    sections: ImportSection[],
    onSaved: () => Promise<void>,
  ) => Promise<void>;
}

interface ClientImportControl {
  held: HeldImport | null;
  /** The request on its way, if any. Nothing else starts until it ends. */
  working: ImportWork | null;
  /** Why the last file picked was not taken. It stays until the next pick. */
  pickError: string | null;
  error: string | null;
  pickConfig: (file: File) => Promise<void>;
  pickCategories: (file: File) => Promise<void>;
  /** Reads the upload again with its folders where the pairs put them. */
  setPathMap: (pathMap: readonly PathPair[]) => Promise<void>;
  refresh: () => Promise<void>;
  apply: (sections: ImportSection[]) => Promise<void>;
  toggle: (section: ImportSection, checked: boolean) => void;
  /** Asks for the password when an apply needs it checked; the step draws it. */
  passwordCheck: ReactNode;
}

/** Changes what one slot holds. */
export type HoldImport = (slot: ImportSlot, held: HeldImport | null) => void;

/** Each slot's upload, for the steps that show a part of it. */
export function useClientImports(
  held: HeldImports,
  onHold: HoldImport,
): Record<ImportSlot, ClientImportControl> {
  const slots: Record<ImportSlot, SlotImport> = {
    usenet: useClientImport("usenet", held.usenet, onHold),
    torrents: useClientImport("torrents", held.torrents, onHold),
  };
  // What one slot saved may be in the other's file too, and shows as saved there.
  const applying =
    (slot: ImportSlot): ClientImportControl["apply"] =>
    (sections) =>
      slots[slot].apply(sections, async () => {
        const other = slotToReread(slot, held);
        if (other !== null) {
          await slots[other].refresh();
        }
      });
  return {
    usenet: { ...slots.usenet, apply: applying("usenet") },
    torrents: { ...slots.torrents, apply: applying("torrents") },
  };
}

/** Reads and applies the upload one slot holds. */
function useClientImport(
  slot: ImportSlot,
  held: HeldImport | null,
  onHold: HoldImport,
): SlotImport {
  const t = useTranslate();
  const onHeld = (next: HeldImport | null) => onHold(slot, next);
  const [, previewConfig] = useMutation<
    { previewClientConfig: ClientConfigPreview },
    { input: ClientConfigInput }
  >(PREVIEW_CLIENT_CONFIG_MUTATION);
  const [, applyConfig] = useMutation<
    { applyClientConfig: { sections: SectionOutcome[] } },
    { input: ClientConfigInput; sections: ImportSection[] }
  >(APPLY_CLIENT_CONFIG_MUTATION);
  const [working, setWorking] = useState<ImportWork | null>(null);
  const [pickError, setPickError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  /** The path mapping being read with; a later one takes its place. */
  const mapping = useRef<readonly PathPair[] | null>(null);

  const { run, dialog } = usePasswordCheck();

  const read = async (file: File): Promise<HeldFile | null> => {
    const result = await readConfigFile(file);
    switch (result.kind) {
      case "read":
        return result.file;
      case "refused":
        setPickError(t(refusalKey(result.code)));
        return null;
      case "unreadable":
        setPickError(t("next.proxies.configUnreadable"));
        return null;
    }
  };

  const preview = async (
    input: ClientConfigInput,
    onError: (message: string) => void,
  ): Promise<ClientConfigPreview | null> => {
    const result = await previewConfig({ input });
    if (result.error) {
      onError(configRefusal(t, result.error));
    }
    return result.data?.previewClientConfig ?? null;
  };

  const send = async (
    sections: ImportSection[],
    onSaved: () => Promise<void>,
  ): Promise<CheckedOutcome> => {
    if (held === null) {
      return "done";
    }
    setWorking("apply");
    setError(null);
    const input = clientConfigInput(
      held.config,
      held.categories,
      held.preview.client,
      held.pathMap,
    );
    const result = await applyConfig({ input, sections });
    if (result.error) {
      setError(configRefusal(t, result.error));
    }
    const outcomes = result.data?.applyClientConfig.sections;
    if (outcomes) {
      // Read again: what was saved is marked so, and a script may be found
      // in a directory that was only now set.
      const found = await preview(input, setError);
      onHeld(
        withOutcomes({ ...held, preview: found ?? held.preview }, outcomes),
      );
      await onSaved();
    }
    setWorking(null);
    return needsPasswordCheck(result.error) ? "password" : "done";
  };

  return {
    held,
    working,
    pickError,
    error,
    passwordCheck: dialog,
    pickConfig: async (picked) => {
      setWorking("preview");
      setPickError(null);
      setError(null);
      const config = await read(picked);
      const pathMap = held?.pathMap ?? [];
      const found =
        config === null
          ? null
          : await preview(
              clientConfigInput(config, null, undefined, pathMap),
              setPickError,
            );
      const taken =
        config === null || found === null
          ? null
          : takeConfig(slot, config, found, pathMap);
      if (taken?.kind === "refused") {
        setPickError(t(refusalKey(taken.code)));
      }
      onHeld(heldAfterPick(held, taken));
      setWorking(null);
    },
    pickCategories: async (picked) => {
      if (held === null) {
        return;
      }
      setWorking("preview");
      setPickError(null);
      setError(null);
      const categories = await read(picked);
      const found =
        categories === null
          ? null
          : await preview(
              clientConfigInput(
                held.config,
                categories,
                undefined,
                held.pathMap,
              ),
              setPickError,
            );
      if (found !== null) {
        onHeld({ ...held, categories, preview: found });
      }
      setWorking(null);
    },
    setPathMap: async (pathMap) => {
      if (
        held === null ||
        samePairs(pathMap, mapping.current ?? held.pathMap)
      ) {
        return;
      }
      mapping.current = pathMap;
      setWorking("map");
      setError(null);
      const current = () => mapping.current === pathMap;
      const found = await preview(
        clientConfigInput(
          held.config,
          held.categories,
          held.preview.client,
          pathMap,
        ),
        (message) => {
          if (current()) {
            setError(message);
          }
        },
      );
      if (!current()) {
        return;
      }
      mapping.current = null;
      if (found !== null) {
        onHeld({ ...held, pathMap, preview: found });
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
        clientConfigInput(
          held.config,
          held.categories,
          held.preview.client,
          held.pathMap,
        ),
        setError,
      );
      if (found !== null) {
        onHeld({ ...held, preview: found });
      }
      setWorking(null);
    },
    apply: (sections, onSaved) => run(() => send(sections, onSaved)),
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

/** Takes one config file for each interest that is on; each is applied on its own. */
export function ImportStep({
  held,
  onHold,
  interests,
  onBack,
  onContinue,
}: {
  held: HeldImports;
  onHold: HoldImport;
  interests: Interests;
  onBack: () => void;
  onContinue: () => void;
}) {
  const t = useTranslate();
  const controls = useClientImports(held, onHold);
  const slots = shownSlots(interests);
  // Both slots save into the same settings, so one waits for the other.
  const busy = slots.some((slot) => controls[slot].working !== null);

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
              for (const slot of slots) {
                onHold(slot, null);
              }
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
      {slots.map((slot) => (
        <ImportSlotForm
          key={slot}
          slot={slot}
          control={controls[slot]}
          busy={busy}
        />
      ))}
    </StepBody>
  );
}

function slotLabelKey(slot: ImportSlot): string {
  switch (slot) {
    case "usenet":
      return "next.protocol.usenet";
    case "torrents":
      return "next.settings.panel.torrents";
  }
}

/** One slot: its file, what was found in it, and what applying that came to. */
function ImportSlotForm({
  slot,
  control,
  busy,
}: {
  slot: ImportSlot;
  control: ClientImportControl;
  /** This slot or the other one is at work. */
  busy: boolean;
}) {
  const t = useTranslate();
  const { held } = control;
  const label = t(slotLabelKey(slot));
  const files = offeredFiles(slot);
  const sections = held === null ? [] : selectedSections(held, slot);
  const pathStyle = usePathStyle();
  const [pathMap, setPathMap] = useState<readonly MapRow[]>(() =>
    (held?.pathMap ?? []).map((pair, key) => ({ ...pair, key })),
  );

  return (
    <section
      aria-label={label}
      data-testid={firstRunIds.importSlot(slot)}
      className="flex min-w-0 flex-col gap-4 border-t border-wv-hairline pt-5 first-of-type:border-t-0 first-of-type:pt-0"
    >
      <Eyebrow tone="rail">{label}</Eyebrow>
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
      {held === null ? null : (
        <FormField label={t("next.torrentImport.pathMap")}>
          {/* The rows bring the settings page's own padding. */}
          <div className="-mx-4 -my-3 sm:-mx-6">
            <PathMap
              rows={pathMap}
              pathStyle={pathStyle}
              problemKey={pathMapProblemKey}
              disabled={busy && control.working !== "map"}
              onChange={setPathMap}
              onCommit={(rows) =>
                void control.setPathMap(sentPairs(rows, pathStyle))
              }
            />
          </div>
        </FormField>
      )}
      {control.working === "preview" || control.working === "map" ? (
        <div role="status" className="flex items-center gap-3">
          <LoadingMark className="h-5" />
        </div>
      ) : null}
      {held === null ? null : (
        <>
          <ul className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
            {IMPORT_SECTIONS.filter(
              (section) =>
                sectionOffered(section, slot) &&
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
      {control.pickError ? <ErrorLine>{control.pickError}</ErrorLine> : null}
      {control.error ? <ErrorLine>{control.error}</ErrorLine> : null}
      {control.passwordCheck}
    </section>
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
          {preview.folders.map(({ kind, path, mappedPath, state }, index) => (
            <ValueLine key={index} label={t(folderKindLabelKey(kind))}>
              <FolderCell written={path} mapped={mappedPath} state={state} />
            </ValueLine>
          ))}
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
            >
              {category.folder === null ? null : (
                <FolderCell
                  written={category.folder}
                  mapped={category.mappedFolder}
                  state={category.folderState}
                />
              )}
            </Item>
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
          {preview.torrentSettings.map(({ setting, value, mappedPath }) => (
            <ValueLine key={setting} label={t(torrentSettingLabelKey(setting))}>
              <FolderPath
                written={torrentSettingValue(t, setting, value)}
                mapped={mappedPath}
              />
            </ValueLine>
          ))}
        </dl>
      );
  }
}

function ItemList({ children }: { children: ReactNode }) {
  return <ul className="flex flex-wrap gap-x-4 gap-y-1.5">{children}</ul>;
}

/** Where a folder is, and under it as the config has it when that is elsewhere. */
function FolderPath({
  written,
  mapped,
}: {
  written: string;
  mapped: string | null;
}) {
  const lines = folderLines(written, mapped);
  return (
    <span className="flex min-w-0 flex-col">
      <span className="break-all">{lines.path}</span>
      {lines.written === null ? null : (
        <span className="break-all text-wv-muted">{lines.written}</span>
      )}
    </span>
  );
}

/** A folder's path, marked when it cannot be used. */
function FolderCell({
  written,
  mapped,
  state,
}: {
  written: string;
  mapped: string | null;
  state: ImportFolderState | null;
}) {
  const t = useTranslate();
  const mark = state === null ? null : folderStateLabelKey(state);
  return (
    <>
      <FolderPath written={written} mapped={mapped} />
      {mark === null ? null : <StateChip label={t(mark)} tone="bad" />}
    </>
  );
}

function Item({
  name,
  saved,
  children,
}: {
  name: string;
  saved: boolean;
  children?: ReactNode;
}) {
  const t = useTranslate();
  return (
    <li className="flex min-w-0 items-center gap-2 font-wv-mono text-[12px] text-wv-muted">
      <span className="min-w-0 break-all">{name}</span>
      {children}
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
      {outcome.refused.map((refusal, index) => (
        <span key={index} className="break-words text-wv-error-text">
          {`${refusal.name}: ${importRefusalText(t, refusal)}`}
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
    case "NOT_VALID":
    case "AMBIGUOUS":
      return "bad";
  }
}

/** The scripts one slot's upload names, and whether each is in the scripts directory. */
export function ImportedScripts({
  slot,
  control,
  disabled,
}: {
  slot: ImportSlot;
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
    <div
      data-testid={firstRunIds.importSlot(slot)}
      className="flex flex-col gap-3"
    >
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
