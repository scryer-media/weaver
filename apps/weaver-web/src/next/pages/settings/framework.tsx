// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { picked } from "../../data/named";
import {
  Fragment,
  createContext,
  memo,
  useContext,
  useEffect,
  useEffectEvent,
  useId,
  useLayoutEffect,
  useMemo,
  useState,
  useSyncExternalStore,
  type CSSProperties,
  type ReactNode,
} from "react";
import { createPortal } from "react-dom";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate } from "@/lib/context/translate-context";
import { Eyebrow, EmptyState, SectionHeader } from "@/next/components/chrome";
import { PathField } from "@/next/features/DirectoryBrowserDialog";
import {
  NumberField,
  numberUnit,
  PrimaryButton,
  MultiSelect,
  SecondaryButton,
  Segmented,
  Select,
  Slider,
  TextArea,
  TimeField,
  TextField,
  Toggle,
} from "@/next/components/controls";
import { TextWithPath } from "@/next/components/PathText";
import { FormRow } from "@/next/components/rows";
import {
  Card,
  GroupHeading,
  RecordCard,
  SheetRow,
  type RecordCardModel,
} from "@/next/components/cards";
import { onTv } from "@/next/components/tv-frame";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import { COLS_CLASS, columnStyle } from "@/next/components/columns";
import type { IconName } from "@/next/components/icons";
import type { DraftFate } from "@/lib/form-edits";
import { cn } from "@/lib/utils";
import { testIds } from "@/next/testids";
import {
  filterBlocks,
  holdsTarget,
  revealTarget,
  searchItems,
  type SearchItem,
  type SearchRegistry,
  type SettingTarget,
} from "./search";

/**
 * The settings screen's shared machinery.
 *
 * Every panel declares itself as data — sections of labelled fields, or a
 * table of records — and one renderer draws all of them. That is what makes
 * the search box, the empty state and the "a section with no surviving rows
 * disappears" rule work identically on eleven panels without any of them
 * implementing it.
 *
 * Save and Revert live in the shell's top bar, so the mounted panel registers
 * its dirty state and its two handlers here.
 */

/* ------------------------------------------------------------------- fields */

export interface SelectOption {
  value: string;
  label: string;
  /** Shown and not offered; a segmented control greys it out. */
  disabled?: boolean;
}

/**
 * A select or segmented control over a closed set of values: what it hands
 * back is the value of one of its own options. A null value is none of them.
 */
export function choiceControl<T extends string>({
  value,
  options,
  onChange,
  ...rest
}: {
  kind: "select" | "segmented";
  value: T | null;
  options: readonly (Omit<SelectOption, "value"> & { value: T })[];
  onChange: (next: T) => void;
  className?: string;
}): FieldControl {
  return {
    ...rest,
    value: value ?? "",
    options,
    onChange: picked(options, onChange),
  };
}

export type FieldControl =
  | {
      kind: "toggle";
      value: boolean;
      onChange: (next: boolean) => void;
      disabled?: boolean;
    }
  | {
      kind: "select";
      value: string;
      options: readonly SelectOption[];
      onChange: (next: string) => void;
      className?: string;
    }
  | {
      kind: "multiselect";
      values: readonly string[];
      options: readonly SelectOption[];
      onChange: (next: string[]) => void;
      /** What the control says while nothing is chosen. */
      placeholder: string;
      className?: string;
    }
  | {
      kind: "segmented";
      value: string;
      options: readonly SelectOption[];
      onChange: (next: string) => void;
    }
  | {
      kind: "text";
      value: string;
      onChange: (next: string) => void;
      placeholder?: string;
      mono?: boolean;
      type?: "text" | "password" | "url";
      className?: string;
      autoComplete?: string;
      /** Keep password managers out. Defaults to on for a password that is not the Weaver login. */
      secret?: boolean;
      /** The value as typed, when the field is left or Enter is pressed in it. */
      onCommit?: (value: string) => void;
    }
  /** A folder on the daemon's filesystem, or a file: typed, or picked with Browse. */
  | {
      kind: "path";
      value: string;
      onChange: (next: string) => void;
      /** The path, when the field is left, Enter is pressed in it, or Browse picks one. */
      onCommit?: (value: string) => void;
      placeholder?: string;
      pick?: "folder" | "file";
      /** The folder Browse opens in while the field is empty. */
      browseFrom?: string;
    }
  | {
      kind: "number";
      /** Null while nothing is set: the box is empty and shows `ghost`. */
      value: number | null;
      onChange: (next: number) => void;
      /** What an empty box shows: the value in effect while none is set. */
      ghost?: string;
      /** Emptying the box sets nothing. */
      onClear?: () => void;
      min?: number;
      max?: number;
      step?: number;
      suffix?: string;
      /** What stands for the unit while the box holds 0, for a 0 that means no limit. */
      zeroSuffix?: string;
      /** Decimal places the value keeps; whole numbers when omitted. */
      precision?: number;
    }
  | {
      kind: "textarea";
      value: string;
      onChange: (next: string) => void;
      rows?: number;
      placeholder?: string;
      /** Keep password managers out, for key material. */
      secret?: boolean;
      disabled?: boolean;
      /** The text, when the field is left. */
      onCommit?: (value: string) => void;
    }
  | { kind: "time"; value: string; onChange: (next: string) => void }
  | {
      kind: "slider";
      value: number;
      min: number;
      max: number;
      step: number;
      onChange: (next: number) => void;
      display: string;
    }
  /** A value the daemon owns and the UI only reports. */
  | { kind: "static"; value: ReactNode }
  | {
      kind: "custom";
      control: ReactNode;
      /** At touch width the row shows this and opens the control in a sheet. */
      summary?: string;
    };

export interface FieldSpec {
  id: string;
  label: string;
  help?: string;
  /** The path `help` names, which wraps between its names. */
  helpPath?: string;
  /** What the setting does that its label does not say: data leaving, or a loss. */
  warning?: string;
  /** Extra text the search box should match — a path, a host, a unit. */
  keywords?: string;
  control: FieldControl;
  /**
   * For a row that only means something behind another row's toggle: `true`
   * slides it shut, `false` slides it open. Rows without it are always shown.
   */
  collapsed?: boolean;
  /** The control alone, centered across the row, with no label beside it; the label still names it for search. */
  wide?: boolean;
  /** The control under the label and help at full width, for one too wide to sit beside them. */
  stacked?: boolean;
  /** A short line under the control, such as what an inherited value gives. */
  under?: string;
}

/** Draw one field's control. Shared by the panels and by the record editor. */
export function FieldControlView({ spec }: { spec: FieldSpec }) {
  const control = spec.control;
  const testId = testIds.field(spec.id);
  switch (control.kind) {
    case "toggle":
      return (
        <Toggle
          checked={control.value}
          onChange={control.onChange}
          label={spec.label}
          disabled={control.disabled}
          testId={testId}
        />
      );
    case "select":
      return (
        <Select
          value={control.value}
          options={control.options}
          onChange={control.onChange}
          label={spec.label}
          className={control.className}
          testId={testId}
        />
      );
    case "multiselect":
      return (
        <MultiSelect
          values={control.values}
          options={control.options}
          onChange={control.onChange}
          label={spec.label}
          placeholder={control.placeholder}
          className={control.className}
          testId={testId}
        />
      );
    case "segmented":
      return (
        <Segmented
          value={control.value}
          options={control.options}
          onChange={control.onChange}
          label={spec.label}
          testId={testId}
        />
      );
    case "text": {
      const commit = control.onCommit;
      return (
        <TextField
          value={control.value}
          onChange={control.onChange}
          onBlur={commit ? () => commit(control.value) : undefined}
          onKeyDown={
            commit
              ? (event) => {
                  if (event.key === "Enter") {
                    commit(event.currentTarget.value);
                  }
                }
              : undefined
          }
          label={spec.label}
          placeholder={control.placeholder}
          mono={control.mono ?? true}
          type={control.type}
          autoComplete={control.autoComplete}
          secret={control.secret}
          className={control.className ?? "w-[268px] max-w-full"}
          testId={testId}
        />
      );
    }
    case "path":
      return (
        <PathField
          value={control.value}
          onChange={control.onChange}
          onCommit={control.onCommit}
          label={spec.label}
          placeholder={control.placeholder}
          pick={control.pick}
          browseFrom={control.browseFrom}
          testId={testId}
        />
      );
    case "number":
      return (
        <NumberField
          value={control.value}
          onChange={control.onChange}
          label={spec.label}
          min={control.min}
          max={control.max}
          step={control.step}
          suffix={control.suffix}
          zeroSuffix={control.zeroSuffix}
          precision={control.precision}
          ghost={control.ghost}
          onClear={control.onClear}
          testId={testId}
        />
      );
    case "textarea":
      return (
        <TextArea
          value={control.value}
          onChange={control.onChange}
          onBlur={
            control.onCommit
              ? () => control.onCommit?.(control.value)
              : undefined
          }
          label={spec.label}
          rows={control.rows}
          placeholder={control.placeholder}
          secret={control.secret}
          disabled={control.disabled}
          testId={testId}
        />
      );
    case "time":
      return (
        <TimeField
          value={control.value}
          onChange={control.onChange}
          label={spec.label}
          testId={testId}
        />
      );
    case "slider":
      return (
        <Slider
          value={control.value}
          min={control.min}
          max={control.max}
          step={control.step}
          onChange={control.onChange}
          label={spec.label}
          display={control.display}
          testId={testId}
        />
      );
    case "static":
      return (
        <div
          data-testid={testId}
          className="max-w-[380px] text-right font-wv-mono text-[12px] break-all text-wv-muted"
        >
          {control.value}
        </div>
      );
    case "custom":
      return <>{control.control}</>;
  }
}

/** A run of fields as form rows — the body of a settings section, or a dialog. */
export function FieldRows({ fields }: { fields: readonly FieldSpec[] }) {
  return (
    <>
      {fields.map((field) => (
        <FieldRow key={field.id} field={field} />
      ))}
    </>
  );
}

function helpOf({ help, helpPath }: FieldSpec): ReactNode {
  return help === undefined || helpPath === undefined ? (
    help
  ) : (
    <TextWithPath text={help} path={helpPath} />
  );
}

/** A field's warning as it is drawn beside its control, and under its help. */
function warningOf({ id, warning }: FieldSpec): ReactNode {
  return warning === undefined ? undefined : (
    <span
      data-testid={testIds.fieldWarning(id)}
      className="block text-[12px] leading-[1.5] text-wv-warn"
    >
      {warning}
    </span>
  );
}

function helpAndWarningOf(field: FieldSpec): ReactNode {
  return field.warning === undefined ? (
    helpOf(field)
  ) : (
    <>
      {helpOf(field)}
      {warningOf(field)}
    </>
  );
}

/** One field's row; a field a panel kept from its last render is not drawn again. */
const FieldRow = memo(function FieldRow({ field }: { field: FieldSpec }) {
  const phone = useTouchLayout();
  const row = phone ? (
    <PhoneFieldRow field={field} />
  ) : field.wide ? (
    <div className="flex justify-center border-b border-wv-hairline px-4 py-[14px] sm:px-6">
      <FieldControlView spec={field} />
    </div>
  ) : (
    <FormRow
      label={field.label}
      help={helpAndWarningOf(field)}
      helpTestId={testIds.fieldHelp(field.id)}
      stacked={field.stacked}
    >
      {field.under === undefined ? (
        <FieldControlView spec={field} />
      ) : (
        <div className="flex min-w-0 flex-col items-start gap-[6px] sm:items-end">
          <FieldControlView spec={field} />
          <div className="font-wv-mono text-[11.5px] text-wv-muted">
            {field.under}
          </div>
        </div>
      )}
    </FormRow>
  );
  return (
    <div data-wv-setting-field={field.id}>
      {field.collapsed === undefined ? (
        row
      ) : (
        <Fold open={!field.collapsed}>{row}</Fold>
      )}
    </div>
  );
});

/**
 * What a row shows for a field whose control opens in a sheet, or `undefined`
 * for one drawn in the row itself: a switch, a choice of a few, a value the
 * daemon reports, or a control of the panel's own.
 */
function sheetSummary(control: FieldControl): string | undefined {
  switch (control.kind) {
    case "select":
      return (
        control.options.find((option) => option.value === control.value)
          ?.label ?? control.value
      );
    case "multiselect":
      return control.values.length === 0
        ? control.placeholder
        : control.options
            .filter((option) => control.values.includes(option.value))
            .map((option) => option.label)
            .join(", ");
    case "text":
      return control.type === "password" && control.value !== ""
        ? "••••••••"
        : control.value || (control.placeholder ?? "");
    case "path":
      return control.value || (control.placeholder ?? "");
    case "number":
      if (control.value === null) {
        return control.suffix === undefined || control.ghost === undefined
          ? (control.ghost ?? "")
          : `${control.ghost} ${control.suffix}`;
      }
      return control.suffix === undefined
        ? String(control.value)
        : `${control.value} ${numberUnit(control.value, control.suffix, control.zeroSuffix)}`;
    case "textarea":
      return control.secret && control.value !== ""
        ? "••••••••"
        : (control.value.split("\n")[0] ?? "");
    case "time":
      return control.value;
    case "slider":
      return control.display;
    case "custom":
      return control.summary;
    default:
      return undefined;
  }
}

/**
 * A field at phone width. A switch sits at the right of its label, and a
 * choice of a few or a control of the panel's own sits under it at full
 * width. Any other field is a row showing its label and value; tapping it
 * opens a sheet holding the same control, with the field's help. The help
 * stays out of the list, read only by assistive technology there.
 */
function PhoneFieldRow({ field }: { field: FieldSpec }) {
  const summary = sheetSummary(field.control);
  const labelId = useId();
  const help =
    field.help === undefined ? null : (
      <div data-testid={testIds.fieldHelp(field.id)} className="sr-only">
        {helpOf(field)}
      </div>
    );
  const under =
    field.under === undefined ? null : (
      <div className="font-wv-mono text-[12px] text-wv-muted">
        {field.under}
      </div>
    );

  if (summary !== undefined) {
    return (
      <>
        <SheetRow
          label={field.label}
          value={summary}
          help={helpAndWarningOf(field)}
          below={field.under}
          testId={testIds.fieldRow(field.id)}
          className={PHONE_ROW_EDGE}
        >
          <FieldControlView spec={field} />
        </SheetRow>
        {help}
      </>
    );
  }

  if (field.control.kind === "toggle" || field.control.kind === "static") {
    return (
      <div
        className={cn(
          PHONE_ROW_EDGE,
          "flex min-h-[60px] items-center gap-[14px] px-4 py-[10px]",
        )}
      >
        <div className="flex min-w-0 flex-1 flex-col gap-[2px]">
          <span
            id={labelId}
            className="text-[15px] leading-5 text-wv-fg [overflow-wrap:anywhere]"
          >
            {field.label}
          </span>
          {field.control.kind === "static" ? (
            <div
              data-testid={testIds.field(field.id)}
              className="font-wv-mono text-[13px] leading-[18px] break-all text-wv-muted"
            >
              {field.control.value}
            </div>
          ) : null}
          {under}
          {warningOf(field)}
          {help}
        </div>
        {field.control.kind === "toggle" ? (
          <FieldControlView spec={field} />
        ) : null}
      </div>
    );
  }

  return (
    <div
      className={cn(
        PHONE_ROW_EDGE,
        "flex flex-col gap-[14px] px-4 pt-[14px] pb-4",
      )}
    >
      {field.wide ? null : (
        <span className="text-[15px] leading-5 text-wv-fg">{field.label}</span>
      )}
      {warningOf(field)}
      {help}
      <div className="flex min-w-0 flex-col [&>*]:w-full [&>*]:max-w-full [&>*]:text-left [&>:not(button)]:items-stretch [&>*>button]:flex-[1_0_auto] [&>*>button]:justify-center">
        <FieldControlView spec={field} />
      </div>
      {under}
    </div>
  );
}

/** Rows in a phone card are split by hairlines; the card hides the last one. */
const PHONE_ROW_EDGE = "border-b border-wv-card-line";

/**
 * Anything that slides shut and open: a row behind another row's toggle, or
 * a run of rows behind a choice. Animating the grid track from 0fr to 1fr
 * slides it to its real height without measuring it; `inert` keeps a shut
 * fold out of the tab order and away from assistive technology.
 */
export function Fold({
  open,
  children,
}: {
  open: boolean;
  children: ReactNode;
}) {
  return (
    <div
      inert={!open}
      className={cn(
        "grid transition-[grid-template-rows,opacity] duration-200 ease-out motion-reduce:transition-none",
        open ? "grid-rows-[1fr] opacity-100" : "grid-rows-[0fr] opacity-0",
      )}
    >
      <div className="min-h-0 overflow-hidden">{children}</div>
    </div>
  );
}

/* ------------------------------------------------------------------- blocks */

export interface SettingsSectionModel {
  kind: "section";
  id: string;
  title: string;
  /** A chip beside the title, such as the beta marker. */
  tag?: ReactNode;
  note?: ReactNode;
  fields: FieldSpec[];
}

export interface SettingsTableRowModel {
  id: string;
  /** Everything about this record the search box should match. */
  searchText: string;
  cells: ReactNode[];
  /**
   * How many columns each cell takes, for a row that holds fewer values than
   * the table has columns. A cell without an entry takes one.
   */
  spans?: number[];
  /**
   * Set on a row that opens in place rather than into an editor: whether it
   * is open now. The table's `onRowClick` toggles it.
   */
  expanded?: boolean;
  /** What an open row shows under its columns, across the whole table. */
  detail?: ReactNode;
  /** How the touch layout draws the row; without it, its cells stack behind their headers. */
  touch?: RecordCardModel;
}

/** The rows of one kind in a table that lists several kinds under the same columns. */
export interface SettingsTableGroupModel {
  id: string;
  title: string;
  rows: SettingsTableRowModel[];
}

export interface SettingsTableModel {
  kind: "table";
  id: string;
  title: string;
  /** A chip beside the title, such as the beta marker. */
  tag?: ReactNode;
  note?: ReactNode;
  /** Raw `grid-template-columns`, so panels keep the handoff's exact tracks. */
  columns: string;
  /**
   * Narrower tracks from 640px up to 1024px, for a table whose `columns`
   * need more than a tablet's width. `columns` takes over at 1024px.
   */
  columnsSm?: string;
  /** Its columns need more than the panel's column: see `PANEL_COLUMN`. */
  wide?: boolean;
  headers: ReactNode[];
  /** The columns whose header and cells sit centred, such as a lone toggle. */
  centered?: number[];
  rows: SettingsTableRowModel[];
  /**
   * Rows that fall into kinds: each group follows `rows` under a heading of
   * its own, and a group with no rows is not drawn. One list with headings
   * keeps one set of columns and one "Add", where a table per kind repeats both.
   */
  groups?: SettingsTableGroupModel[];
  onRowClick?: (id: string) => void;
  empty?: string;
  /**
   * Why the list could not be read, drawn in place of the empty state: a list
   * that failed to load is not an empty one.
   */
  failure?: { message: string; retry: { label: string; onClick: () => void } };
  /**
   * This list's "Add", centred under the table whether or not it has rows.
   * Every list is added to from the same place, so it is never in the top bar.
   */
  add?: { label: string; onClick: () => void; disabled?: boolean };
  /**
   * The one action a list with no Add is worked through, such as Compare,
   * centred under the table where an Add would be.
   */
  action?: { label: string; icon: IconName; onClick: () => void };
  /** What the action opens, drawn under it. */
  below?: ReactNode;
  /**
   * A trailing row of the table's other actions, such as "Clear history".
   * The top bar carries a panel's actions; a table that owns more than one
   * list carries the ones that belong to that list.
   */
  footer?: ReactNode;
  /** At touch width, each row is a card of its own instead of a row of one card. */
  touchCards?: boolean;
}

/** An escape hatch for the few surfaces that are neither form nor table. */
export interface SettingsCustomModel {
  kind: "custom";
  id: string;
  title: string;
  /** A chip beside the title, such as the beta marker. */
  tag?: ReactNode;
  note?: ReactNode;
  searchText: string;
  body: ReactNode;
  /** The body needs more than the panel's column: see `PANEL_COLUMN`. */
  wide?: boolean;
  /** The body takes the page's whole width, for a drawing that needs it. */
  full?: boolean;
  /** At touch width the body draws its own cards, so it is not put in one. */
  touchCards?: boolean;
}

export type SettingsBlock =
  SettingsSectionModel | SettingsTableModel | SettingsCustomModel;

/**
 * Render a panel's blocks, filtered by the shell's search box.
 *
 * Without a query the blocks draw where the panel put them. With one, the
 * shell mounts every panel, and each list of blocks reports what it found, for
 * the list under the search box, the headings and the shell's empty state.
 * The open panel stays drawn whole until the cross-panel results are asked
 * for; then every page is hidden and each list draws only what matched, under
 * that panel's heading.
 * Blocks a panel kept from its last render are not filtered or drawn again.
 */
export const SettingsBlocks = memo(function SettingsBlocks({
  blocks,
  loading = false,
}: {
  blocks: readonly (SettingsBlock | null)[];
  /** The panel's settings are still on its way; its fields would only show blanks. */
  loading?: boolean;
}) {
  const t = useTranslate();
  const search = useContext(SearchContext);
  const scope = useContext(PanelScopeContext);
  const results = useContext(ResultsContext);
  const resultsHost = useContext(ResultsHostContext);
  const { revealed } = useContext(ArrivalContext);
  const asking = search.trim() !== "";
  // Outside a panel's place in the settings area there are no results to ask for.
  const searching = asking && (results || scope === null);

  const present = blocks.filter(
    (block): block is SettingsBlock => block !== null,
  );
  const items = asking && !loading ? searchItems(present, search) : NO_ITEMS;
  const visible = searching
    ? filterBlocks(present, search)
    : revealed === null
      ? present
      : revealTarget(present, revealed);
  useReport(items.length, loading, items);
  useArrival(present, !loading && !searching && scope?.active === true);

  // A panel there only to answer the query has no page to draw.
  if (asking && !searching && scope?.active === false) {
    return null;
  }

  if (searching && scope !== null) {
    // The panel's own page is hidden while searching; the matches belong in
    // the results, under the panel's heading.
    if (loading || visible.length === 0 || resultsHost === null) {
      return null;
    }
    return createPortal(<BlockList blocks={visible} />, resultsHost);
  }

  if (loading) {
    return <EmptyState loading title={t("next.common.loading")} />;
  }

  if (visible.length === 0) {
    return (
      <EmptyState
        title={
          !searching
            ? t("next.settings.nothingHere")
            : t("next.settings.noMatch", { search: search.trim() })
        }
      />
    );
  }

  return <BlockList blocks={visible} />;
});

/**
 * Tell the search what this part of a panel found, while there is a query.
 *
 * `SettingsBlocks` reports for itself; a panel that draws its blocks only
 * once its data arrives reports `pending` until then, so the search says
 * "loading" rather than "no match" while that panel cannot answer yet. A
 * layout effect, so the first frame of a search already knows.
 */
export function useSearchReport(count: number, pending: boolean): void {
  useReport(count, pending, NO_ITEMS);
}

const NO_ITEMS: readonly SearchItem[] = [];

function useReport(
  count: number,
  pending: boolean,
  items: readonly SearchItem[],
): void {
  const { registry } = useShell();
  const asking = useContext(AskingContext);
  const scope = useContext(PanelScopeContext);
  const key = useId();
  const slug = scope?.slug ?? null;

  useLayoutEffect(() => {
    if (asking && slug !== null) {
      registry.report(key, slug, { count, loading: pending, items });
    }
  }, [asking, count, items, key, pending, registry, slug]);

  // Apart from the report, so a list whose answer changes keeps its place
  // among its panel's.
  useLayoutEffect(() => {
    if (asking && slug !== null) {
      return () => registry.remove(key);
    }
  }, [asking, key, registry, slug]);
}

/** How long a setting stays highlighted: the length of `wv-landed` in the theme. */
const LANDED_MS = 2500;

/** What `target` names, as the open panel draws it. */
function targetElement({ block, field }: SettingTarget): Element | null {
  const section = document.querySelector(
    `[data-wv-setting-block="${CSS.escape(block)}"]`,
  );
  return field === null
    ? section
    : (section?.querySelector(
        `[data-wv-setting-field="${CSS.escape(field)}"]`,
      ) ?? null);
}

/** Bring the setting the address names into view and highlight it, once these blocks draw it. */
function useArrival(blocks: readonly SettingsBlock[], drawn: boolean): void {
  const { target, onShown } = useContext(ArrivalContext);
  const shown = useEffectEvent(onShown);
  const here = drawn && target !== null && holdsTarget(blocks, target);

  useEffect(() => {
    const element = here && target !== null ? targetElement(target) : null;
    if (element === null) {
      return;
    }
    const still =
      window.matchMedia?.("(prefers-reduced-motion: reduce)").matches === true;
    element.scrollIntoView({
      block: "center",
      behavior: still ? "auto" : "smooth",
    });
    element.setAttribute("data-wv-landed", "");
    const timer = window.setTimeout(() => shown(), LANDED_MS);
    return () => {
      window.clearTimeout(timer);
      element.removeAttribute("data-wv-landed");
    };
  }, [here, target]);
}

/** Blocks drawn as they are, with no search over them; the first-run setup draws them outside the settings area. */
export function BlockList({ blocks }: { blocks: readonly SettingsBlock[] }) {
  return (
    <>
      {blocks.map((block) => (
        <BlockView key={block.id} block={block} />
      ))}
    </>
  );
}

/** One block; a block a panel kept from its last render is not drawn again. */
const BlockView = memo(function BlockView({ block }: { block: SettingsBlock }) {
  const phone = useTouchLayout();
  if (phone) {
    // A list of cards under headings of their own needs no heading over them.
    const grouped =
      block.kind === "table" &&
      block.touchCards === true &&
      block.rows.length === 0 &&
      (block.groups ?? []).some((group) => group.rows.length > 0);
    return (
      <section
        aria-label={block.title}
        data-testid={testIds.section(block.id)}
        data-wv-setting-block={block.id}
        className="flex flex-none flex-col"
      >
        {grouped ? null : (
          <GroupHeading
            aside={block.note}
            testId={testIds.sectionNote(block.id)}
          >
            <span className="flex items-center gap-2">
              {block.title}
              {block.tag}
            </span>
          </GroupHeading>
        )}
        {block.kind === "table" && block.touchCards ? (
          <SettingsTable block={block} />
        ) : block.kind === "custom" && block.touchCards ? (
          block.body
        ) : (
          <Card>
            <div className="-mb-px flex flex-col">
              {block.kind === "section" ? (
                <FieldRows fields={block.fields} />
              ) : null}
              {block.kind === "custom" ? block.body : null}
              {block.kind === "table" ? <SettingsTable block={block} /> : null}
            </div>
          </Card>
        )}
      </section>
    );
  }
  return (
    <section
      aria-label={block.title}
      data-testid={testIds.section(block.id)}
      data-wv-setting-block={block.id}
      data-wv-wide={block.kind !== "section" && block.wide ? "" : undefined}
      data-wv-full={block.kind === "custom" && block.full ? "" : undefined}
      className="flex flex-none flex-col"
    >
      <SectionHeader
        label={block.title}
        tag={block.tag}
        note={block.note}
        noteTestId={testIds.sectionNote(block.id)}
      />
      {block.kind === "section" ? <FieldRows fields={block.fields} /> : null}
      {block.kind === "custom" ? block.body : null}
      {block.kind === "table" ? <SettingsTable block={block} /> : null}
    </section>
  );
});

/**
 * A settings table: columns from 640px up, a stack of cards below it.
 *
 * These tables are five columns of machine values — host, connections, transport,
 * role, actions — and the widest of them wants about 640px before its tracks
 * start lying about what they hold. Dropping columns would hide configuration
 * the panel exists to edit, so from 640px the table keeps them all and takes
 * its own scroller instead of pushing the page sideways. The scrollbar stays
 * visible there, unlike the tab strips: a table has no other cue that there is
 * more.
 *
 * Below 640px the same rows fold to one column, each cell on its own line
 * behind its header as a label, and a cell with no header (the actions) last
 * and to the right. It is one DOM switched by CSS: the tracks sit on `wv-cols`
 * with a single column at the base width, the labels hide from 640px, and a
 * cell's span applies only from 640px, so it cannot open implicit columns in
 * the stack.
 *
 * The TV app's panel is as narrow, beside its list, so a row that says how the
 * touch layout draws it is drawn that way there, without column headers.
 */
function SettingsTable({ block }: { block: SettingsTableModel }) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const tv = androidApp() === "tv";
  const cards = touch || tv;
  const groups = (block.groups ?? []).filter((group) => group.rows.length > 0);
  const headed =
    !tv ||
    [block, ...groups].some(({ rows }) =>
      rows.some((entry) => entry.touch === undefined),
    );
  const tracks = columnStyle({
    base: "minmax(0, 1fr)",
    sm: block.columnsSm ?? block.columns,
    ...(block.columnsSm === undefined ? {} : { lg: block.columns }),
  });
  const row = (entry: SettingsTableRowModel) => {
    const onRowClick = block.onRowClick;
    const interactive = typeof onRowClick === "function";
    // A row that opens in place is a disclosure: it says whether it is open,
    // names what it opens, and answers Space as a button does.
    const disclosure = interactive && entry.expanded !== undefined;
    const detailId = `${block.id}-detail-${entry.id}`;
    const rowProps = {
      "data-row-id": entry.id,
      "data-testid": testIds.row(block.id, entry.id),
      ...(interactive
        ? {
            role: "button",
            tabIndex: 0,
            ...(disclosure
              ? {
                  "aria-expanded": entry.expanded,
                  "aria-controls": entry.expanded ? detailId : undefined,
                }
              : {}),
            onClick: () => onRowClick?.(entry.id),
            onKeyDown: (event: React.KeyboardEvent) => {
              // A key pressed on a control in the row is that control's.
              if (event.target !== event.currentTarget) return;
              if (event.key === "Enter" || (disclosure && event.key === " ")) {
                event.preventDefault();
                onRowClick?.(entry.id);
              }
            },
          }
        : {}),
    };
    const line =
      cards && entry.touch !== undefined ? (
        <RecordCard
          key={disclosure ? undefined : entry.id}
          model={entry.touch}
          opens={interactive && !disclosure}
          rowProps={rowProps}
          className={
            touch && block.touchCards
              ? "mx-3 mb-2 rounded-wv-card border border-wv-card-edge bg-wv-card"
              : tv
                ? "sm:px-6"
                : undefined
          }
        />
      ) : (
        <div
          key={disclosure ? undefined : entry.id}
          {...rowProps}
          className={`${COLS_CLASS} grid items-center gap-x-5 gap-y-2 sm:gap-y-5 border-b border-wv-hairline px-4 sm:px-6 py-3 text-[12.5px] text-wv-fg hover:bg-wv-cell-hover${
            interactive ? " cursor-pointer" : ""
          }`}
          style={tracks}
        >
          {entry.cells.map((cell, index) => {
            const span = entry.spans?.[index] ?? 1;
            // A spanning cell starts at the column whose header labels it.
            const column = entry.cells
              .slice(0, index)
              .reduce<number>(
                (sum, _, before) => sum + (entry.spans?.[before] ?? 1),
                0,
              );
            const header = block.headers[column];
            const labelled =
              header !== undefined && header !== null && header !== "";
            const centered = block.centered?.includes(index) ?? false;
            return (
              <div
                key={index}
                className={cn(
                  "flex min-w-0 items-center gap-3",
                  !labelled && "order-last justify-end sm:order-none",
                  centered
                    ? "sm:justify-center"
                    : !labelled && "sm:justify-start",
                  span > 1 && "sm:[grid-column:var(--wv-span)]",
                )}
                style={
                  span > 1
                    ? ({ "--wv-span": `span ${span}` } as CSSProperties)
                    : undefined
                }
              >
                {labelled ? (
                  <Eyebrow
                    tone="rail"
                    className="w-[104px] flex-none truncate text-[9.5px] sm:hidden"
                  >
                    {header}
                  </Eyebrow>
                ) : null}
                {cell}
              </div>
            );
          })}
        </div>
      );
    if (!disclosure) {
      return line;
    }
    return (
      <Fragment key={entry.id}>
        {line}
        {entry.expanded ? (
          <div
            id={detailId}
            className="border-b border-wv-hairline px-4 sm:px-6 pt-1 pb-4"
          >
            {entry.detail}
          </div>
        ) : null}
      </Fragment>
    );
  };
  return (
    <>
      <div className="min-w-0 overflow-x-auto">
        <div className={headed ? "sm:min-w-[640px]" : undefined}>
          {headed ? (
            <div
              className={`${COLS_CLASS} hidden items-center gap-5 border-b border-wv-hairline px-4 sm:grid sm:px-6 py-2`}
              style={tracks}
            >
              {block.headers.map((header, index) => (
                <Eyebrow
                  key={index}
                  tone="rail"
                  className={`truncate${block.centered?.includes(index) ? " text-center" : ""}`}
                >
                  {header}
                </Eyebrow>
              ))}
            </div>
          ) : null}
          {block.rows.length === 0 &&
          groups.length === 0 &&
          block.failure !== undefined ? (
            <div
              role="alert"
              data-testid={testIds.tableEmpty(block.id)}
              className={`flex items-center gap-4 px-4 sm:px-6 py-5 text-[13px] text-wv-error-text${
                block.add === undefined ? "" : " border-b border-wv-hairline"
              }${block.touchCards ? " wv-touch-card" : ""}`}
            >
              <span className="min-w-0">{block.failure.message}</span>
              <SecondaryButton
                size="compact"
                icon="reset"
                onClick={block.failure.retry.onClick}
              >
                {block.failure.retry.label}
              </SecondaryButton>
            </div>
          ) : block.rows.length === 0 && groups.length === 0 ? (
            <div
              data-testid={testIds.tableEmpty(block.id)}
              className={`px-4 sm:px-6 py-5 text-[13px] text-wv-muted${
                block.add === undefined ? "" : " border-b border-wv-hairline"
              }${block.touchCards ? " wv-touch-card" : ""}`}
            >
              {block.empty ?? t("next.settings.nothingConfigured")}
            </div>
          ) : (
            <>
              {block.rows.map(row)}
              {groups.map((group) => (
                <section
                  key={group.id}
                  aria-label={group.title}
                  data-testid={testIds.rowGroup(block.id, group.id)}
                >
                  {touch && block.touchCards ? (
                    <GroupHeading>{group.title}</GroupHeading>
                  ) : (
                    <div className="border-b border-wv-hairline px-4 sm:px-6 pb-2 pt-4">
                      <Eyebrow>{group.title}</Eyebrow>
                    </div>
                  )}
                  {group.rows.map(row)}
                </section>
              ))}
            </>
          )}
          {block.footer === undefined ? null : (
            <div className="flex flex-none items-center justify-end gap-[10px] border-b border-wv-hairline px-4 sm:px-6 py-[10px]">
              {block.footer}
            </div>
          )}
        </div>
      </div>
      {/* Outside the scroller, so it centres on the width in view and not on the table's. */}
      {block.add === undefined ? null : (
        <div className="flex flex-none justify-center px-4 sm:px-6 py-3">
          <PrimaryButton
            icon="add"
            onClick={block.add.onClick}
            disabled={block.add.disabled}
            testId={testIds.tableAdd(block.id)}
          >
            {block.add.label}
          </PrimaryButton>
        </div>
      )}
      {block.action === undefined ? null : (
        <div className="flex flex-none justify-center px-4 sm:px-6 py-3">
          <PrimaryButton
            icon={block.action.icon}
            onClick={block.action.onClick}
            testId={testIds.tableAction(block.id)}
          >
            {block.action.label}
          </PrimaryButton>
        </div>
      )}
      {block.below}
    </>
  );
}

/* -------------------------------------------------------------------- shell */

export type DraftFateAt = (
  from: URLSearchParams,
  to: URLSearchParams,
) => DraftFate;

export interface PanelFlags {
  /** The panel is edited as a draft: Save and Revert have something to act on. */
  saves: boolean;
  dirty: boolean;
  /**
   * Whether leaving loses something typed, where that is not the same as
   * having something to save: a new record as it was offered has not been
   * edited.
   */
  edited?: boolean;
  /** Revert has edits to drop on a panel that has no Save. */
  reverts?: boolean;
  /** What a move to another query of its panel does to a draft; it is kept unless this says not. */
  fate?: DraftFateAt;
  busy: boolean;
  /** Replaces the status bar's "All changes saved" — a result, or a failure. */
  status: ReactNode;
  /** Colour the status line as a failure rather than as progress. */
  failed: boolean;
}

interface PanelActions {
  save: () => void;
  revert: () => void;
}

interface ShellApi {
  actionsRef: { current: PanelActions | null };
  setFlags: (flags: PanelFlags) => void;
  /** What each panel's lists found for the search, for the headings and the empty state. */
  registry: SearchRegistry;
}

const ShellContext = createContext<ShellApi | null>(null);

/** The setting an address named, and what came of it. */
export interface SettingArrival {
  /** What to bring into view and highlight; a new object each time an address names one. */
  target: SettingTarget | null;
  /** The field that stays open though its toggle is off: the last target of this panel. */
  revealed: SettingTarget | null;
  /** The highlight is over. */
  onShown: () => void;
}

const NO_ARRIVAL: SettingArrival = {
  target: null,
  revealed: null,
  onShown: () => {},
};

// The query, whether there is one, whether its results stand for the page, and
// the top bar's slot each reach only the components that read them: a keystroke
// or the slot arriving does not draw every panel again.
const SearchContext = createContext("");
const AskingContext = createContext(false);
const ResultsContext = createContext(true);
const ArrivalContext = createContext<SettingArrival>(NO_ARRIVAL);
const ControlsHostContext = createContext<HTMLElement | null>(null);

export function SettingsShellProvider({
  search,
  results = true,
  arrival = NO_ARRIVAL,
  actionsRef,
  setFlags,
  controlsHost,
  registry,
  children,
}: ShellApi & {
  search: string;
  /** While there is a query, its results across the panels stand for the open page. */
  results?: boolean;
  arrival?: SettingArrival;
  controlsHost: HTMLElement | null;
  children: ReactNode;
}) {
  const asking = search.trim() !== "";
  const value = useMemo<ShellApi>(
    () => ({ actionsRef, setFlags, registry }),
    [actionsRef, registry, setFlags],
  );
  return (
    <ShellContext.Provider value={value}>
      <SearchContext.Provider value={search}>
        <AskingContext.Provider value={asking}>
          <ResultsContext.Provider value={results}>
            <ArrivalContext.Provider value={arrival}>
              <ControlsHostContext.Provider value={controlsHost}>
                {children}
              </ControlsHostContext.Provider>
            </ArrivalContext.Provider>
          </ResultsContext.Provider>
        </AskingContext.Provider>
      </SearchContext.Provider>
    </ShellContext.Provider>
  );
}

function useShell(): ShellApi {
  const shell = useContext(ShellContext);
  if (!shell) {
    throw new Error("Settings panels must render inside SettingsShellProvider");
  }
  return shell;
}

/** Whether the results of a query stand for the open page. */
export function useSettingsResultsShown(): boolean {
  const asking = useContext(AskingContext);
  const results = useContext(ResultsContext);
  return asking && results;
}

/* -------------------------------------------------------------- panel scope */

interface PanelScope {
  slug: string;
  /** The panel the route names: the one whose Save, Revert and controls the top bar carries. */
  active: boolean;
}

const PanelScopeContext = createContext<PanelScope | null>(null);

/** Where this panel's search matches draw, under its heading; apart, so its arrival draws only the blocks. */
const ResultsHostContext = createContext<HTMLElement | null>(null);

/** The slug of the panel this component renders in, or null outside one. */
export function useSettingsPanelSlug(): string | null {
  return useContext(PanelScopeContext)?.slug ?? null;
}

/**
 * Whether this panel is the open one. Only the open panel is mounted unless
 * the search box has a query; then every panel is, to answer it, and the
 * others must keep their hands off the top bar and the URL.
 */
export function useSettingsPanelActive(): boolean {
  return useContext(PanelScopeContext)?.active ?? true;
}

/**
 * How wide what a panel draws may get, in the middle of the page: every part
 * of a page takes the width of the page's column, `--wv-sheet` twice over,
 * and all of the page where any part is marked `data-wv-full`. What scrolls
 * the parts sets the column and draws its ground: see `SHEET` in the settings
 * page. It goes on whatever holds the parts, so a panel says nothing of it.
 * The TV app lays its panels out itself.
 */
const PANEL_COLUMN =
  "[&>*]:mx-auto [&>*]:w-full [&>*]:max-w-[calc(var(--wv-sheet)*2)] [&>.contents>*]:mx-auto [&>.contents>*]:w-full [&>.contents>*]:max-w-[calc(var(--wv-sheet)*2)] [&:has([data-wv-full])>*]:max-w-none [&:has([data-wv-full])>.contents>*]:max-w-none";

/**
 * One panel's place in the settings area.
 *
 * It draws the open panel's page, and keeps another's, mounted to answer a
 * query, hidden. With the query's results shown it hides every page — the
 * panel stays mounted, so an open panel keeps its unsaved edits — and draws a
 * heading with whatever the panel's lists found beneath it, or nothing when
 * they found nothing. The open panel's matches stay live; another panel's are
 * a preview, and its heading or a click on them opens that panel with the
 * query kept.
 */
export function SettingsPanelScope({
  slug,
  active,
  title,
  onOpen,
  children,
}: {
  slug: string;
  active: boolean;
  title: string;
  onOpen: () => void;
  children: ReactNode;
}) {
  const t = useTranslate();
  const { registry } = useShell();
  const searching = useSettingsResultsShown();
  const [resultsHost, setResultsHost] = useState<HTMLElement | null>(null);
  const found = useSyncExternalStore(
    registry.subscribe,
    () => registry.panel(slug).count,
  );
  const scope = useMemo<PanelScope>(() => ({ slug, active }), [active, slug]);
  const shown = searching && found > 0;
  const column = onTv() ? undefined : PANEL_COLUMN;

  return (
    <PanelScopeContext.Provider value={scope}>
      {/* Matches draw there only while searching, so its arrival on mount draws nothing else. */}
      <ResultsHostContext.Provider value={searching ? resultsHost : null}>
        <section
          aria-label={title}
          hidden={!shown}
          className="flex flex-none flex-col"
        >
          <div
            className={cn(
              "flex items-center gap-[10px] border-b border-wv-hairline bg-wv-list px-4 pt-5 pb-2 sm:px-6",
              !onTv() &&
                "mx-auto w-full max-w-[calc(var(--wv-sheet)*2)] [section:has([data-wv-full])>&]:max-w-none",
            )}
          >
            {active ? (
              <span className="text-[13px] font-medium text-wv-fg">
                {title}
              </span>
            ) : (
              <button
                type="button"
                onClick={onOpen}
                aria-label={t("next.settings.searchOpenPanel", {
                  panel: title,
                })}
                className="cursor-pointer text-[13px] font-medium text-wv-fg underline-offset-4 hover:underline"
              >
                {title}
              </button>
            )}
            {active ? (
              <Eyebrow className="ml-auto">
                {t("next.settings.searchOpenNow")}
              </Eyebrow>
            ) : null}
          </div>
          {/*
            Another panel's matches are a preview: its Save and Revert are not
            in the top bar, so an edit made here could not be kept. `inert`
            keeps them out of reach, and a click anywhere on them opens the
            panel, where they are live.
          */}
          <div
            onClick={active ? undefined : onOpen}
            className={active ? undefined : "cursor-pointer opacity-80"}
          >
            <div
              ref={setResultsHost}
              inert={!active}
              className={cn("flex flex-col", column)}
            />
          </div>
        </section>
        <div
          className={cn(searching || !active ? "hidden" : "contents", column)}
        >
          {children}
        </div>
      </ResultsHostContext.Provider>
    </PanelScopeContext.Provider>
  );
}

/**
 * A panel's own controls, teleported into the top bar's left slot.
 *
 * A portal rather than shell state: the node is a new element on every render,
 * and storing it in state above would loop.
 */
export function PanelControls({ children }: { children: ReactNode }) {
  const controlsHost = useContext(ControlsHostContext);
  const active = useSettingsPanelActive();
  return controlsHost && active ? createPortal(children, controlsHost) : null;
}

/**
 * Publish a panel's dirty state and its Save/Revert handlers to the top bar.
 *
 * The handlers go through a ref for the same reason: they are fresh closures
 * each render, and shell state would re-render the panel that set them.
 */
export function usePanelState({
  dirty,
  edited = dirty,
  fate,
  busy = false,
  status = null,
  failed = false,
  save,
  revert,
}: {
  dirty: boolean;
  edited?: boolean;
  /** One function for good: a fresh one each render would publish each time. */
  fate?: DraftFateAt;
  busy?: boolean;
  status?: ReactNode;
  failed?: boolean;
  save: () => void;
  revert: () => void;
}): void {
  const { actionsRef, setFlags } = useShell();
  // A panel mounted only to answer the search does not own the top bar.
  const active = useSettingsPanelActive();

  useEffect(() => {
    if (active) {
      actionsRef.current = { save, revert };
    }
  });

  useEffect(() => {
    if (active) {
      setFlags({ saves: true, dirty, edited, fate, busy, status, failed });
    }
  }, [active, busy, dirty, edited, failed, fate, setFlags, status]);

  useEffect(() => {
    if (!active) {
      return;
    }
    return () => {
      actionsRef.current = null;
      setFlags({
        saves: false,
        dirty: false,
        busy: false,
        status: null,
        failed: false,
      });
    };
  }, [actionsRef, active, setFlags]);
}

/**
 * Publish a status line and nothing else.
 *
 * The list-shaped panels write the moment a dialog is confirmed, so Save and
 * Revert have nothing to act on — but a sync report or a failed delete still
 * belongs in the status bar. One with a Save of its own beside its fields names
 * those as `edits`: leaving them loses what was typed. `inHeader` gives them
 * the top bar's Revert.
 */
export function usePanelStatus(
  status: ReactNode,
  failed = false,
  edits?: { edited: boolean; revert: () => void; inHeader?: boolean },
): void {
  const { actionsRef, setFlags } = useShell();
  const active = useSettingsPanelActive();
  const edited = edits?.edited ?? false;
  const reverts = edited && edits?.inHeader === true;

  useEffect(() => {
    if (active && edits) {
      actionsRef.current = { save: () => {}, revert: edits.revert };
    }
  });

  useEffect(() => {
    if (active) {
      setFlags({
        saves: false,
        dirty: false,
        edited,
        reverts,
        busy: false,
        status,
        failed,
      });
    }
  }, [active, edited, failed, reverts, setFlags, status]);

  useEffect(() => {
    if (!active) {
      return;
    }
    return () => {
      actionsRef.current = null;
      setFlags({
        saves: false,
        dirty: false,
        busy: false,
        status: null,
        failed: false,
      });
    };
  }, [actionsRef, active, setFlags]);
}

/**
 * A draft of a server-held record.
 *
 * Re-seeds whenever the server's value changes, unless the draft is dirty — a
 * live refetch must never throw away half-typed edits.
 */
export interface Draft<T> {
  value: T | null;
  dirty: boolean;
  set: (patch: Partial<T>) => void;
  replace: (next: T) => void;
  revert: () => void;
  markSaved: () => void;
}

export function useDraft<T>(source: T | null, onEdit?: () => void): Draft<T> {
  const [draft, setDraft] = useState<T | null>(source);
  const [dirty, setDirty] = useState(false);
  // Reads `dirty` as it stands without re-seeding when only `dirty` changes.
  const reseed = useEffectEvent((next: T) => {
    if (!dirty) {
      setDraft(next);
    }
  });

  useEffect(() => {
    if (source !== null) {
      reseed(source);
    }
  }, [source]);

  return {
    value: draft,
    dirty,
    set: (patch: Partial<T>) => {
      setDraft((current) =>
        current === null ? current : { ...current, ...patch },
      );
      setDirty(true);
      onEdit?.();
    },
    replace: (next: T) => {
      setDraft(next);
      setDirty(true);
      onEdit?.();
    },
    revert: () => {
      setDraft(source);
      setDirty(false);
    },
    markSaved: () => setDirty(false),
  };
}
