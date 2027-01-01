// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { CheckBox, Select } from "../../components/controls";
import type { SecretRef } from "../../data/secrets";
import type { SecretChoices } from "./useSecretChoices";

/** The picker's entry that opens the editor of a new secret; no secret has it as its id. */
const CREATE_SECRET = "\u0000create";

/** Which saved secret a field links: one of those there are, a new one, or none. */
export function SecretPicker({
  label,
  chosen,
  saved,
  choices,
  onChoose,
  testId,
}: {
  label: string;
  /** The id of the secret it links; null while it links none. */
  chosen: string | null;
  /** The secret it was saved with, for one the list does not hold. */
  saved: SecretRef | null;
  choices: SecretChoices;
  onChoose: (id: string | null) => void;
  testId?: string;
}) {
  const t = useTranslate();
  const listed = choices.secrets.map(({ id, name }) => ({
    value: id,
    label: name,
  }));
  const unlisted =
    chosen === null || listed.some(({ value }) => value === chosen)
      ? []
      : [
          {
            value: chosen,
            label: saved?.id === chosen ? saved.name : chosen,
          },
        ];
  return (
    <Select
      label={label}
      value={chosen ?? ""}
      // A text field's width, so that the fields' boxes line up whichever kind each is.
      className="w-[268px] max-w-full"
      options={[
        // It clears the link: a prompt while nothing is linked, and "No secret" once something is.
        {
          value: "",
          label: t(
            chosen === null
              ? "next.postProcessing.chooseSecret"
              : "next.postProcessing.noSecret",
          ),
        },
        ...listed,
        ...unlisted,
        { value: CREATE_SECRET, label: t("next.postProcessing.createSecret") },
      ]}
      onChange={(next) => {
        if (next === CREATE_SECRET) choices.create(({ id }) => onChoose(id));
        else onChoose(next === "" ? null : next);
      }}
      testId={testId}
    />
  );
}

/** The box that switches a field between what is typed and a saved secret, named on screen. */
export function SecretBox({
  name,
  checked,
  onChange,
  testId,
}: {
  /** What the field is called. */
  name: string;
  checked: boolean;
  onChange: (next: boolean) => void;
  testId?: string;
}) {
  const t = useTranslate();
  return (
    <label className="flex flex-none cursor-pointer items-center gap-2 text-[12.5px] text-wv-secondary">
      <CheckBox
        checked={checked}
        onChange={onChange}
        label={t("next.postProcessing.inputIsSecret", { name })}
        testId={testId}
      />
      {t("next.postProcessing.secret")}
    </label>
  );
}
