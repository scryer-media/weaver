// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { testIds } from "@/next/testids";
import { TextField } from "../../components/controls";
import { StoredSecret } from "../../components/StoredSecret";
import type { SecretRef } from "../../data/secrets";
import {
  linkedChoice,
  switchedChoice,
  type SecretChoice,
  type SecretEdit,
} from "./choice";
import { FieldProblemText, type FieldProblem } from "./FieldProblem";
import { SecretBox, SecretPicker } from "./SecretPicker";
import type { SecretChoices } from "./useSecretChoices";

/**
 * A password or signing secret: typed into `children`, or picked from the saved
 * secrets once the box is ticked, with what a refusal said of the picked one.
 */
export function SecretField({
  id,
  label,
  choice,
  saved,
  choices,
  problem,
  onChange,
  children,
}: {
  id: string;
  label: string;
  choice: SecretChoice;
  /** The secret it is linked to as saved. */
  saved: SecretRef | null;
  choices: SecretChoices;
  problem: FieldProblem | null;
  onChange: (next: SecretChoice) => void;
  children: ReactNode;
}) {
  const testId = testIds.field(id);
  return (
    <div className="flex min-w-0 flex-col items-start gap-[6px] sm:items-end wv-touch:w-full">
      <div className="flex min-w-0 max-w-full flex-wrap items-center gap-2 sm:justify-end">
        {choice.kind === "typed" ? (
          children
        ) : (
          <SecretPicker
            label={label}
            chosen={choice.kind === "linked" ? choice.id : null}
            saved={saved}
            choices={choices}
            onChoose={(chosen) => onChange(linkedChoice(chosen, saved))}
            testId={testId}
          />
        )}
        <SecretBox
          name={label}
          checked={choice.kind !== "typed"}
          onChange={(linked) => onChange(switchedChoice(linked, saved))}
          testId={testIds.option(testId, "secret")}
        />
      </div>
      <FieldProblemText problem={problem} />
    </div>
  );
}

/** The password as it is typed: over a stored one, which is kept while it is blank, or into an empty field. */
export function PasswordInput({
  label,
  stored,
  edit,
  onEdit,
  testId,
}: {
  label: string;
  stored: boolean;
  edit: SecretEdit;
  onEdit: (next: SecretEdit) => void;
  testId: string;
}) {
  const type = (text: string) => onEdit(text === "" ? undefined : text);
  return stored ? (
    <StoredSecret
      label={label}
      edit={edit}
      password
      onText={type}
      onCleared={(cleared) => onEdit(cleared ? null : undefined)}
      testId={testId}
    />
  ) : (
    <TextField
      label={label}
      type="password"
      secret
      value={edit ?? ""}
      className="w-[268px] max-w-full"
      onChange={type}
      testId={testId}
    />
  );
}
