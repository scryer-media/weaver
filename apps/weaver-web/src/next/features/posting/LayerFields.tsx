// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import type { Translate } from "@/lib/context/translate-context";
import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "../../components/controls";
import {
  FieldControlView,
  FieldRows,
  type FieldSpec,
} from "../../pages/settings/framework";
import {
  POSTING_FIELDS,
  fieldLayer,
  inheritedValue,
  parseGroups,
  type PostingField,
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

const NUMBER_FIELDS = new Set<PostingField>([
  "articleBytes",
  "lineLength",
  "checkDelayMs",
  "laneCount",
]);

/** Fields that are a switch: on, off, or taken from the layer beneath. */
const SWITCH_FIELDS = new Set<PostingField>(["check", "compress"]);

const CHOICES: Partial<Record<PostingField, readonly string[]>> = {
  obfuscation: ["NONE", "NAMES", "FULL"],
  check: ["true", "false"],
  recovery: ["NONE", "PAR_2", "PAR_3", "PAR_2_AND_PAR_3"],
  packaging: ["DIRECT", "SEVEN_Z"],
  compress: ["true", "false"],
};

/**
 * The rows of one layer of posting settings: each field with the layer its
 * value comes from under it and a reset that takes the field back to the
 * layer beneath. `profile` and `defaults` are the layers under the edited
 * one, null where there is none; `resolved` is what a plan resolved, which
 * names the built-in values.
 */
export function LayerFields({
  value,
  onChange,
  profile,
  defaults,
  resolved,
}: {
  value: PostingSettingsLayer;
  onChange: (next: PostingSettingsLayer) => void;
  profile: PostingSettingsLayer | null;
  defaults: PostingSettingsLayer | null;
  resolved: PostingSettingsLayer | null;
}) {
  const t = useTranslate();
  // Newsgroups are typed as a list; the text is kept as typed between changes.
  const [groupsText, setGroupsText] = useState(value.groups?.join(", ") ?? "");
  const groupsShown =
    parseGroups(groupsText).join(",") === (value.groups ?? []).join(",")
      ? groupsText
      : (value.groups?.join(", ") ?? "");

  const patch = (field: PostingField, next: unknown) =>
    onChange({ ...value, [field]: next });

  const fields: FieldSpec[] = POSTING_FIELDS.map((field) => {
    const layer = fieldLayer(field, value, profile, defaults);
    const below =
      shown(t, field, inheritedValue(field, profile, defaults)) ??
      shown(t, field, resolved?.[field]) ??
      t("next.posting.layer.BUILT_IN");
    const label = t(`next.posting.field.${field}`);
    let inner: FieldSpec;
    const choices = CHOICES[field];
    if (choices) {
      const current = value[field];
      inner = {
        id: `posting-${field}`,
        label,
        control: {
          kind: "select",
          value: current === null ? "" : String(current),
          options: [
            { value: "", label: t("next.posting.inherit", { value: below }) },
            ...choices.map((choice) => ({
              value: choice,
              label: SWITCH_FIELDS.has(field)
                ? t(choice === "true" ? "next.posting.on" : "next.posting.off")
                : t(`next.posting.${field}.${choice}`),
            })),
          ],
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
          placeholder: below,
          onChange: (next) => {
            setGroupsText(next);
            const groups = parseGroups(next);
            patch(field, groups.length ? groups : null);
          },
        },
      };
    } else if (NUMBER_FIELDS.has(field)) {
      const current = value[field];
      inner = {
        id: `posting-${field}`,
        label,
        control: {
          kind: "text",
          value: current === null ? "" : String(current),
          placeholder: below,
          onChange: (next) => {
            const trimmed = next.trim();
            const number = Number(trimmed);
            patch(
              field,
              trimmed === "" || !Number.isFinite(number)
                ? null
                : Math.max(0, Math.trunc(number)),
            );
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
          placeholder: below,
          onChange: (next) => patch(field, next.trim() === "" ? null : next),
        },
      };
    }
    return {
      id: inner.id,
      label,
      help: t(`next.posting.help.${field}`),
      under: t(`next.posting.layer.${layer}`),
      control: {
        kind: "custom",
        control: (
          <span className="flex flex-col items-start gap-2">
            <span className="flex items-center gap-2">
              <FieldControlView spec={inner} />
              {layer === "JOB" ? (
                <SecondaryButton
                  size="compact"
                  icon="reset"
                  title={t("next.posting.reset")}
                  onClick={() => {
                    if (field === "groups") setGroupsText("");
                    patch(field, null);
                  }}
                >
                  {t("next.posting.reset")}
                </SecondaryButton>
              ) : null}
            </span>
            {field === "compress" ? (
              <span
                role="note"
                className="max-w-[360px] rounded-[6px] bg-wv-cell-hover px-3 py-2 text-[12px] leading-[1.5] text-wv-secondary"
              >
                {t("next.posting.compressNote")}
              </span>
            ) : null}
          </span>
        ),
      },
    };
  });

  return <FieldRows fields={fields} />;
}
