// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { useTranslate } from "@/lib/context/translate-context";
import {
  MultiSelect,
  SecondaryButton,
  Segmented,
  Select,
  TextField,
} from "@/next/components/controls";
import { Icon } from "@/next/components/icons";
import { SectionGroup } from "@/next/components/section-group";
import { CHIP } from "@/next/components/Tags";
import { useScriptsOffered } from "@/next/data/use-scripts-offered";
import { testIds } from "@/next/testids";
import {
  addCondition,
  addOutput,
  availableHeads,
  conditionProblems,
  everyHeadChosen,
  fieldOf,
  headOf,
  missingScripts,
  operandOf,
  outputProblems,
  removeCondition,
  removeOutput,
  setConditionComparison,
  setConditionField,
  setConditionValue,
  setConditionValues,
  setJoin,
  setOutputHead,
  setOutputValue,
  setOutputValues,
  type BuilderModel,
  type BuilderSchema,
  type RowProblem,
  type ScriptJob,
} from "./builder-model";
import { choiceLabel, fieldLabel, headLabel } from "./rule-labels";

export type RuleBuilderFormProps = {
  schema: BuilderSchema;
  /** The script jobs a rule can run. */
  scriptJobs: readonly ScriptJob[];
  model: BuilderModel;
  onChange: (model: BuilderModel) => void;
  disabled?: boolean;
  /** Problems the server found in the saved model, by row, shown with the row. */
  serverProblems?: { conditions: RowProblem[]; outputs: RowProblem[] };
};

/** Every control of a row fills its cell. */
const CELL = "w-full min-w-0 disabled:text-wv-disabled";

/** The select value of a field; the name alone can stand in both sections. */
function fieldKey(field: { section: string; name: string }): string {
  return `${field.section}.${field.name}`;
}

/** A field's short texts as chips, with an entry that adds one more. */
function TextEntry({
  id,
  label,
  values,
  onChange,
  disabled,
}: {
  id: string;
  label: string;
  values: readonly string[];
  onChange: (values: string[]) => void;
  disabled: boolean;
}) {
  const t = useTranslate();
  const [draft, setDraft] = useState("");
  const input = useRef<HTMLInputElement>(null);
  const wanted = draft.trim();
  const add = () => {
    if (wanted === "") {
      return;
    }
    if (!values.includes(wanted)) {
      onChange([...values, wanted]);
    }
    setDraft("");
  };
  return (
    <div className="flex min-w-0 flex-col gap-2">
      <span className="flex min-w-0 items-center gap-2">
        <TextField
          ref={input}
          label={label}
          value={draft}
          onChange={setDraft}
          onKeyDown={(event) => {
            if (event.key === "Enter") {
              event.preventDefault();
              add();
            }
          }}
          className="min-w-0 flex-1 disabled:text-wv-disabled"
          testId={testIds.field(id)}
        />
        <SecondaryButton
          icon="add"
          disabled={disabled || wanted === ""}
          onClick={() => {
            add();
            input.current?.focus();
          }}
          testId={testIds.field(`${id}-add`)}
        >
          {t("next.tags.add")}
        </SecondaryButton>
      </span>
      {values.length === 0 ? null : (
        <span className="flex min-w-0 flex-wrap items-center gap-1">
          {values.map((value, index) => {
            const remove = t("next.tags.remove", { tag: value });
            return (
              <span key={value} title={value} className={CHIP}>
                <span className="truncate">{value}</span>
                <button
                  type="button"
                  aria-label={remove}
                  title={remove}
                  disabled={disabled}
                  onClick={() => {
                    onChange(values.filter((_, at) => at !== index));
                    input.current?.focus();
                  }}
                  data-testid={testIds.field(`${id}-remove-${index}`)}
                  className="wv-tap flex-none text-wv-muted hover:text-wv-error disabled:opacity-50"
                >
                  <Icon name="close" size={10} />
                </button>
              </span>
            );
          })}
        </span>
      )}
    </div>
  );
}

/** Stable names for the rows. */
type RowKeys = { keys: readonly number[]; next: number };

function keysFor(current: RowKeys, count: number): RowKeys {
  const missing = count - current.keys.length;
  if (missing <= 0) {
    return { ...current, keys: current.keys.slice(0, count) };
  }
  return {
    keys: [
      ...current.keys,
      ...Array.from({ length: missing }, (_, at) => current.next + at),
    ],
    next: current.next + missing,
  };
}

/** The rows of one section, each with its controls, its problem and a way out. */
function RuleRows({
  id,
  count,
  problems,
  standingProblems,
  disabled,
  addLabel,
  addDisabled,
  onAdd,
  onRemove,
  label,
  gridClassName,
  children,
}: {
  /** Names the rows in their test ids. */
  id: string;
  count: number;
  problems: readonly RowProblem[];
  /** Shown whether or not the row was visited. */
  standingProblems: readonly RowProblem[];
  disabled: boolean;
  addLabel: string;
  addDisabled: boolean;
  onAdd: () => void;
  onRemove: (row: number) => void;
  /** Names a row to a screen reader, before its number. */
  label: string;
  gridClassName: string;
  /** The controls of a row. */
  children: (row: number) => ReactNode;
}) {
  const t = useTranslate();
  const [stored, setStored] = useState<RowKeys>({ keys: [], next: 0 });
  const [touched, setTouched] = useState<ReadonlySet<number>>(new Set());
  const rows = useRef<HTMLDivElement>(null);
  const addButton = useRef<HTMLDivElement>(null);
  const removed = useRef<number | null>(null);
  const visited = useRef<number | null>(null);

  let rowKeys = stored;
  if (stored.keys.length !== count) {
    rowKeys = keysFor(stored, count);
    setStored(rowKeys);
  }

  // The row last clicked or focused is left by a click or focus outside it.
  // A menu sits inside its row in the document, wherever it is drawn, and a
  // control that goes away with its menu moves the focus to no other place.
  const visit = useEffectEvent((target: EventTarget | null) => {
    const row = Array.from(rows.current?.children ?? []).findIndex(
      (entry) => target instanceof Node && entry.contains(target),
    );
    const left = visited.current;
    const entered = rowKeys.keys[row] ?? null;
    visited.current = entered;
    if (left !== null && left !== entered) {
      setTouched((current) =>
        current.has(left) ? current : new Set(current).add(left),
      );
    }
  });
  useEffect(() => {
    const onVisit = (event: Event) => visit(event.target);
    document.addEventListener("pointerdown", onVisit, true);
    document.addEventListener("focusin", onVisit, true);
    return () => {
      document.removeEventListener("pointerdown", onVisit, true);
      document.removeEventListener("focusin", onVisit, true);
    };
  }, []);

  const remove = (row: number) => {
    removed.current = row;
    setStored({
      ...rowKeys,
      keys: rowKeys.keys.filter((_, at) => at !== row),
    });
    onRemove(row);
  };

  // The button that had the focus went with its row.
  useLayoutEffect(() => {
    const row = removed.current;
    if (row === null) {
      return;
    }
    removed.current = null;
    const target =
      rows.current?.children[row]?.querySelector<HTMLElement>(
        "button:enabled, input:enabled",
      ) ??
      addButton.current?.querySelector<HTMLElement>("button:enabled") ??
      rows.current?.lastElementChild?.querySelector<HTMLElement>(
        "button:enabled, input:enabled",
      );
    target?.focus();
  }, [stored]);

  return (
    <>
      <div ref={rows}>
        {rowKeys.keys.map((key, row) => {
          const standing = standingProblems.find((entry) => entry.row === row);
          const client = problems.find((entry) => entry.row === row);
          const problem =
            touched.has(key) || standing !== undefined
              ? (client ?? standing)
              : undefined;
          return (
            <div
              key={key}
              role="group"
              aria-label={`${label} ${row + 1}`}
              data-testid={testIds.row(id, String(row))}
              className="flex min-w-0 items-start gap-2 border-b border-wv-hairline px-4 py-[14px] sm:px-6"
            >
              <div className="flex min-w-0 flex-1 flex-col gap-2">
                <div className={gridClassName}>{children(row)}</div>
                {problem === undefined ? null : (
                  <span
                    role="alert"
                    data-problem={problem.code}
                    data-testid={testIds.field(`${id}-${row}-problem`)}
                    className="text-[12px] leading-[1.45] text-wv-error-text"
                  >
                    {t(`next.rules.builder.problem.${problem.code}`)}
                  </span>
                )}
              </div>
              <SecondaryButton
                className="flex-none px-[10px]"
                title={t("next.common.remove")}
                disabled={disabled}
                onClick={() => remove(row)}
                testId={testIds.field(`${id}-${row}-remove`)}
              >
                <Icon name="remove" size={13} />
              </SecondaryButton>
            </div>
          );
        })}
      </div>
      <div
        ref={addButton}
        className="flex border-b border-wv-hairline px-4 py-[14px] sm:px-6"
      >
        <SecondaryButton
          icon="add"
          disabled={disabled || addDisabled}
          onClick={onAdd}
          testId={testIds.tableAdd(id)}
        >
          {addLabel}
        </SecondaryButton>
      </div>
    </>
  );
}

function ConditionControls({
  schema,
  model,
  row,
  disabled,
  onChange,
}: {
  schema: BuilderSchema;
  model: BuilderModel;
  row: number;
  disabled: boolean;
  onChange: (model: BuilderModel) => void;
}) {
  const t = useTranslate();
  const condition = model.conditions[row];
  if (condition === undefined) {
    return null;
  }
  const field = fieldOf(schema, condition);
  const operand = operandOf(schema, condition);
  const id = `rule-condition-${row}`;
  const valueLabel = t("next.rules.builder.value");
  const groups = {
    SUBJECT: t("next.rules.section.SUBJECT"),
    FACTS: t("next.rules.section.FACTS"),
  };
  // The subject's fields come first, whatever the schema's order.
  const fields = [
    ...schema.fields.filter((entry) => entry.section === "SUBJECT"),
    ...schema.fields.filter((entry) => entry.section === "FACTS"),
  ];

  const operandControl = () => {
    if (field === null || operand === null) {
      return null;
    }
    const setValue = (value: string) =>
      onChange(setConditionValue(model, row, value));
    switch (operand) {
      case "NONE":
        return null;
      case "NUMBER":
        return (
          <TextField
            label={valueLabel}
            value={condition.value}
            onChange={(value) => setValue(value.trim())}
            // A phone's number pad has no minus and no point.
            inputMode={field.kind === "UINT" ? "numeric" : undefined}
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        );
      case "TEXT":
        return field.choices.length > 0 ? (
          <Select
            label={valueLabel}
            value={condition.value}
            placeholder={
              condition.value === ""
                ? valueLabel
                : choiceLabel(t, field.name, condition.value)
            }
            options={field.choices.map((choice) => ({
              value: choice,
              label: choiceLabel(t, field.name, choice),
            }))}
            onChange={setValue}
            disabled={disabled}
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        ) : (
          <TextField
            label={valueLabel}
            value={condition.value}
            onChange={setValue}
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        );
      case "TEXT_SET":
        return field.choices.length > 0 ? (
          <MultiSelect
            label={valueLabel}
            values={condition.values}
            placeholder={valueLabel}
            // A value that is no choice stays listed, so it can be taken out.
            options={[...new Set([...field.choices, ...condition.values])].map(
              (choice) => ({
                value: choice,
                label: choiceLabel(t, field.name, choice),
              }),
            )}
            onChange={(values) =>
              onChange(setConditionValues(model, row, values))
            }
            disabled={disabled}
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        ) : (
          <TextEntry
            key={fieldKey(condition)}
            id={`${id}-value`}
            label={valueLabel}
            values={condition.values}
            onChange={(values) =>
              onChange(setConditionValues(model, row, values))
            }
            disabled={disabled}
          />
        );
      default: {
        const unhandled: never = operand;
        return unhandled;
      }
    }
  };

  return (
    <>
      <Select
        label={t("next.rules.builder.field")}
        value={fieldKey(condition)}
        placeholder={
          condition.name === ""
            ? t("next.rules.builder.field")
            : fieldLabel(t, condition.section, condition.name)
        }
        options={fields.map((entry) => ({
          value: fieldKey(entry),
          label: fieldLabel(t, entry.section, entry.name),
          group: groups[entry.section],
        }))}
        onChange={(value) => {
          const chosen = fields.find((entry) => fieldKey(entry) === value);
          if (chosen !== undefined) {
            onChange(
              setConditionField(
                model,
                row,
                chosen.section,
                chosen.name,
                schema,
              ),
            );
          }
        }}
        disabled={disabled}
        className={CELL}
        testId={testIds.field(`${id}-field`)}
      />
      <Select
        label={t("next.rules.builder.comparison")}
        value={condition.comparison}
        placeholder={
          condition.comparison === ""
            ? t("next.rules.builder.comparison")
            : t(`next.rules.comparison.${condition.comparison}`)
        }
        options={(field?.comparisons ?? []).map(({ comparison }) => ({
          value: comparison,
          label: t(`next.rules.comparison.${comparison}`),
        }))}
        onChange={(comparison) => {
          if (comparison !== "") {
            onChange(setConditionComparison(model, row, comparison, schema));
          }
        }}
        disabled={disabled || field === null}
        className={CELL}
        testId={testIds.field(`${id}-comparison`)}
      />
      {operandControl()}
    </>
  );
}

function OutputControls({
  schema,
  scriptJobs,
  scriptsOffered,
  model,
  row,
  disabled,
  onChange,
}: {
  schema: BuilderSchema;
  scriptJobs: readonly ScriptJob[];
  scriptsOffered: boolean;
  model: BuilderModel;
  row: number;
  disabled: boolean;
  onChange: (model: BuilderModel) => void;
}) {
  const t = useTranslate();
  const output = model.outputs[row];
  if (output === undefined) {
    return null;
  }
  const head = headOf(schema, output);
  const id = `rule-output-${row}`;
  const valueLabel = t("next.rules.builder.value");

  const valueControl = () => {
    if (head === null) {
      return null;
    }
    switch (head.kind) {
      case "FLAG":
        return null;
      case "UINT":
        return (
          <TextField
            label={valueLabel}
            value={output.value}
            onChange={(value) =>
              onChange(setOutputValue(model, row, value.trim()))
            }
            inputMode="numeric"
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        );
      case "TEXT":
        return head.name === "RUN_SCRIPT" ? (
          <Select
            label={valueLabel}
            value={output.value}
            placeholder={output.value || valueLabel}
            options={scriptJobs.map((job) => ({
              value: job.id,
              label: job.enabled
                ? job.name
                : `${job.name} · ${t("next.common.off")}`,
            }))}
            onChange={(value) => onChange(setOutputValue(model, row, value))}
            disabled={disabled}
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        ) : (
          <TextField
            label={valueLabel}
            value={output.value}
            onChange={(value) => onChange(setOutputValue(model, row, value))}
            className={CELL}
            testId={testIds.field(`${id}-value`)}
          />
        );
      case "TEXT_LIST":
        return (
          <TextEntry
            key={output.head}
            id={`${id}-value`}
            label={valueLabel}
            values={output.values}
            onChange={(values) => onChange(setOutputValues(model, row, values))}
            disabled={disabled}
          />
        );
      default: {
        const unhandled: never = head.kind;
        return unhandled;
      }
    }
  };

  return (
    <>
      <Select
        label={t("next.rules.builder.action")}
        value={output.head}
        placeholder={
          output.head === ""
            ? t("next.rules.builder.action")
            : headLabel(t, output.head)
        }
        options={availableHeads(model, schema, row, scriptsOffered).map(
          (entry) => ({
            value: entry.name,
            label: headLabel(t, entry.name),
          }),
        )}
        onChange={(value) => {
          if (value !== "") {
            onChange(setOutputHead(model, row, value, schema));
          }
        }}
        disabled={disabled}
        className={
          head?.destructive && !disabled
            ? `${CELL} !border-wv-danger-border text-wv-error-text hover:!border-wv-danger-border-hover hover:bg-wv-danger-bg-hover`
            : CELL
        }
        testId={testIds.field(`${id}-head`)}
      />
      {valueControl()}
    </>
  );
}

/** A rule as a form: when its conditions hold, then what it does. */
export function RuleBuilderForm({
  schema,
  scriptJobs,
  model,
  onChange,
  disabled = false,
  serverProblems,
}: RuleBuilderFormProps) {
  const t = useTranslate();
  const scriptsOffered = useScriptsOffered();
  const when = t("next.rules.builder.when");
  const then = t("next.rules.builder.then");
  return (
    <fieldset disabled={disabled} className="m-0 min-w-0 border-0 p-0">
      <section aria-label={when} data-testid={testIds.section("rule-when")}>
        <SectionGroup label={when}>
          <div className="flex border-b border-wv-hairline px-4 py-[14px] sm:px-6">
            <Segmented
              label={when}
              value={model.join}
              options={[
                {
                  value: "ALL",
                  label: t("next.rules.builder.joinAll"),
                  disabled,
                },
                {
                  value: "ANY",
                  label: t("next.rules.builder.joinAny"),
                  disabled,
                },
              ]}
              onChange={(join) => onChange(setJoin(model, join))}
              className="wv-touch:w-full"
              testId={testIds.field("rule-join")}
            />
          </div>
          <RuleRows
            id="rule-condition"
            label={when}
            count={model.conditions.length}
            problems={conditionProblems(model, schema)}
            standingProblems={serverProblems?.conditions ?? []}
            disabled={disabled}
            addLabel={t("next.rules.builder.addCondition")}
            addDisabled={model.conditions.length >= schema.maxConditions}
            onAdd={() => onChange(addCondition(model, schema))}
            onRemove={(row) => onChange(removeCondition(model, row))}
            gridClassName="grid min-w-0 gap-2 sm:grid-cols-[minmax(0,1fr)_minmax(0,1fr)_minmax(0,1.4fr)]"
          >
            {(row) => (
              <ConditionControls
                schema={schema}
                model={model}
                row={row}
                disabled={disabled}
                onChange={onChange}
              />
            )}
          </RuleRows>
        </SectionGroup>
      </section>
      <section aria-label={then} data-testid={testIds.section("rule-then")}>
        <SectionGroup label={then}>
          <RuleRows
            id="rule-output"
            label={then}
            count={model.outputs.length}
            problems={outputProblems(model, schema)}
            standingProblems={[
              ...missingScripts(model, scriptJobs),
              ...(serverProblems?.outputs ?? []),
            ]}
            disabled={disabled}
            addLabel={t("next.rules.builder.addAction")}
            addDisabled={everyHeadChosen(model, schema, scriptsOffered)}
            onAdd={() => onChange(addOutput(model, schema, scriptsOffered))}
            onRemove={(row) => onChange(removeOutput(model, row))}
            gridClassName="grid min-w-0 gap-2 sm:grid-cols-[minmax(0,1fr)_minmax(0,1.4fr)]"
          >
            {(row) => (
              <OutputControls
                schema={schema}
                scriptJobs={scriptJobs}
                scriptsOffered={scriptsOffered}
                model={model}
                row={row}
                disabled={disabled}
                onChange={onChange}
              />
            )}
          </RuleRows>
        </SectionGroup>
      </section>
    </fieldset>
  );
}
