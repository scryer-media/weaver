// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTouchLayout } from "../../components/use-touch-layout";
import { useEffect, useState } from "react";
import { useQuery } from "urql";
import { POSTING_BUILT_IN_QUERY } from "@/graphql/posting";
import type { Translate } from "@/lib/context/translate-context";
import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "../../components/controls";
import {
  FieldControlView,
  FieldRows,
  type FieldSpec,
} from "../../pages/settings/framework";
import { formatCount } from "../../data/format";
import {
  POSTING_FIELDS,
  POSTING_NUMBER_BOUNDS,
  fieldLayer,
  inheritedValue,
  layerOf,
  parseGroups,
  numberText,
  offersReset,
  parsePostingNumber,
  refusedNumbers,
  resetNumber,
  type PostingField,
  type PostingNumberField,
  type PostingSettingsLayer,
} from "./data";

/** A field's value as words: a list joined, a switch said, nothing as null. */
function shown(
  t: Translate,
  field: PostingField,
  value: unknown,
): string | null {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.length ? value.join(", ") : null;
  if (typeof value === "boolean")
    return t(value ? "next.posting.on" : "next.posting.off");
  if (field === "obfuscation")
    return t(`next.posting.obfuscation.${String(value)}`);
  if (field === "recovery") return t(`next.posting.recovery.${String(value)}`);
  if (field === "packaging")
    return t(`next.posting.packaging.${String(value)}`);
  return String(value);
}

const isNumberField = (field: PostingField): field is PostingNumberField =>
  field in POSTING_NUMBER_BOUNDS;

/** A numeric field's bounds in words: "64 to 997", or "1 or more" where the server sets no upper bound. */
function rangeText(t: Translate, field: PostingNumberField): string {
  const { min, max } = POSTING_NUMBER_BOUNDS[field];
  return max === null
    ? t("next.posting.rangeAtLeast", { min: formatCount(min) })
    : t("next.posting.range", {
        min: formatCount(min),
        max: formatCount(max),
      });
}

/** Fields that are a switch: on, off, or taken from the layer beneath. */
const SWITCH_FIELDS = new Set<PostingField>(["check", "compress"]);

const CHOICES: Partial<Record<PostingField, readonly string[]>> = {
  obfuscation: ["NONE", "NAMES", "FULL"],
  check: ["true", "false"],
  recovery: ["NONE", "PAR_2", "PAR_2_AND_PAR_3"],
  packaging: ["DIRECT", "SEVEN_Z"],
  compress: ["true", "false"],
};

/**
 * The rows of one layer of posting settings: each field with the layer its
 * value comes from under it and a reset that takes the field back to the
 * layer beneath, and under it the layer the value comes from with the value
 * it gives. `profile` and `defaults` are the layers under the edited one,
 * null where there is none; `resolved` is what a plan resolved. Under them
 * all are Weaver's own values, read once from the server.
 *
 * A numeric field keeps its text as typed; text that is not a whole number
 * inside the server's bounds is refused under the field, leaves the layer as
 * it was, and makes `onValidChange` say false until it is fixed or reset.
 */
export function LayerFields({
  value,
  onChange,
  profile,
  defaults,
  resolved,
  onValidChange,
  archiveFields = [],
}: {
  value: PostingSettingsLayer;
  onChange: (next: PostingSettingsLayer) => void;
  profile: PostingSettingsLayer | null;
  defaults: PostingSettingsLayer | null;
  resolved: PostingSettingsLayer | null;
  onValidChange?: (valid: boolean) => void;
  /** Rows of the form's own, shown under the archive's fields. */
  archiveFields?: FieldSpec[];
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [builtInRead] = useQuery<{
    postingBuiltIn: Partial<PostingSettingsLayer>;
  }>({ query: POSTING_BUILT_IN_QUERY });
  const builtIn = builtInRead.data
    ? layerOf(builtInRead.data.postingBuiltIn)
    : null;
  // Numeric text as typed, by field; a field not here shows its value.
  const [typed, setTyped] = useState<
    Partial<Record<PostingNumberField, string>>
  >({});
  const shownText = (field: PostingNumberField) =>
    numberText(field, typed[field], value[field]);
  const refused = refusedNumbers(typed, value);
  const valid = refused.length === 0;
  useEffect(() => {
    onValidChange?.(valid);
  }, [onValidChange, valid]);
  // A form that goes away holds nothing refused.
  useEffect(() => () => onValidChange?.(true), [onValidChange]);
  // Newsgroups are typed as a list; the text is kept as typed between changes.
  const [groupsText, setGroupsText] = useState(value.groups?.join(", ") ?? "");
  const groupsShown =
    parseGroups(groupsText).join(",") === (value.groups ?? []).join(",")
      ? groupsText
      : (value.groups?.join(", ") ?? "");

  const patch = (field: PostingField, next: unknown) =>
    onChange({ ...value, [field]: next });

  // The recovery the job takes; a job with none has no percentage to set.
  const recovery =
    value.recovery ??
    inheritedValue("recovery", profile, defaults) ??
    resolved?.recovery ??
    builtIn?.recovery ??
    null;
  // Compression applies only to a 7z archive.
  const packaging =
    value.packaging ??
    inheritedValue("packaging", profile, defaults) ??
    resolved?.packaging ??
    builtIn?.packaging ??
    null;
  const offered = POSTING_FIELDS.filter(
    (field) =>
      (field !== "recoveryPercent" || recovery !== "NONE") &&
      (field !== "compress" || packaging === "SEVEN_Z"),
  );

  const fields: FieldSpec[] = offered.map((field) => {
    const layer = fieldLayer(field, value, profile, defaults);
    // What the field gives while this layer leaves it unset.
    const below =
      shown(t, field, inheritedValue(field, profile, defaults)) ??
      shown(t, field, resolved?.[field]) ??
      shown(t, field, builtIn?.[field]) ??
      (!builtIn
        ? null
        : field === "laneCount"
          ? t("next.posting.everyConnection")
          : field === "from"
            ? t("next.posting.randomFrom")
            : t("next.posting.notSet"));
    const layerName = t(`next.posting.layer.${layer}`);
    // Under the field: where its value comes from, and the value when it is
    // not the one typed or chosen here.
    const source =
      layer === "JOB" || below === null ? layerName : `${layerName} · ${below}`;
    const label = t(`next.posting.field.${field}`);
    let inner: FieldSpec;
    let chosen: string | undefined;
    const choices = CHOICES[field];
    if (choices) {
      const current = value[field];
      const options = [
        {
          value: "",
          label:
            below === null
              ? layerName
              : t("next.posting.inherit", { value: below }),
        },
        ...choices.map((choice) => ({
          value: choice,
          label: SWITCH_FIELDS.has(field)
            ? t(choice === "true" ? "next.posting.on" : "next.posting.off")
            : t(`next.posting.${field}.${choice}`),
        })),
      ];
      const selected = current === null ? "" : String(current);
      if (selected !== "") {
        chosen = options.find((option) => option.value === selected)?.label;
      }
      inner = {
        id: `posting-${field}`,
        label,
        control: {
          kind: "select",
          value: selected,
          options,
          onChange: (next) =>
            patch(
              field,
              next === ""
                ? null
                : SWITCH_FIELDS.has(field)
                  ? next === "true"
                  : next,
            ),
        },
      };
    } else if (field === "groups") {
      inner = {
        id: `posting-${field}`,
        label,
        control: {
          kind: "text",
          value: groupsShown,
          placeholder: below ?? undefined,
          onChange: (next) => {
            setGroupsText(next);
            const groups = parseGroups(next);
            patch(field, groups.length ? groups : null);
          },
        },
      };
    } else if (isNumberField(field)) {
      inner = {
        id: `posting-${field}`,
        label,
        control: {
          kind: "text",
          value: shownText(field),
          placeholder: below ?? undefined,
          onChange: (next) => {
            setTyped({ ...typed, [field]: next });
            const parsed = parsePostingNumber(field, next);
            if (parsed.error === null) patch(field, parsed.value);
          },
          className: "w-[160px] max-w-full",
        },
      };
    } else {
      const current = value[field];
      inner = {
        id: `posting-${field}`,
        label,
        control: {
          kind: "text",
          value: typeof current === "string" ? current : "",
          placeholder: below ?? undefined,
          onChange: (next) => patch(field, next.trim() === "" ? null : next),
        },
      };
    }
    const error = refused.find((entry) => entry.field === field)?.error;
    const errorText =
      error && isNumberField(field)
        ? t(
            error === "range"
              ? "next.posting.invalidRange"
              : "next.posting.invalidWhole",
            { range: rangeText(t, field) },
          )
        : null;
    // What the field gives, as its row shows it before it opens.
    const set =
      field === "groups"
        ? groupsShown
        : isNumberField(field)
          ? shownText(field)
          : choices
            ? chosen
            : typeof value[field] === "string"
              ? (value[field] as string)
              : "";
    const summary = [set?.trim() ? set : below, errorText]
      .filter(Boolean)
      .join(" · ");
    return {
      id: inner.id,
      label,
      help: isNumberField(field)
        ? t("next.posting.allowed", { range: rangeText(t, field) })
        : undefined,
      // A touch row that already reads the value does not repeat it.
      under: touch && layer !== "JOB" ? layerName : source,
      control: {
        kind: "custom",
        summary,
        control: (
          <span className="flex flex-col items-start gap-2">
            <span className="flex items-center gap-2">
              <FieldControlView spec={inner} />
              {offersReset(layer, error !== undefined) ? (
                <SecondaryButton
                  size="compact"
                  icon="reset"
                  title={t("next.posting.reset")}
                  onClick={() => {
                    if (isNumberField(field)) {
                      // Refused text goes, and with it the error; the field
                      // follows the layer below.
                      const next = resetNumber(field, typed, value);
                      setTyped(next.typed);
                      if (next.layer !== value) onChange(next.layer);
                      return;
                    }
                    if (field === "groups") setGroupsText("");
                    patch(field, null);
                  }}
                >
                  {t("next.posting.reset")}
                </SecondaryButton>
              ) : null}
            </span>
            {errorText ? (
              <span role="alert" className="text-[12px] text-wv-error-text">
                {errorText}
              </span>
            ) : null}
          </span>
        ),
      },
    };
  });

  // The form's rows follow the last of the archive's own fields.
  const archiveEnd =
    Math.max(offered.indexOf("packaging"), offered.indexOf("compress")) + 1;
  return (
    <FieldRows
      fields={[
        ...fields.slice(0, archiveEnd),
        ...archiveFields,
        ...fields.slice(archiveEnd),
      ]}
    />
  );
}
