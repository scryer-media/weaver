// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  interpreterForm,
  requiredSettingsInput,
  type ExecutionLimits,
  type InterpreterForm,
  type RequiredSettingsInput,
  type SavedInterpreters,
} from "./post-processing-settings.ts";

/** What the setup's scripts step reads: what it shows, and what a save must repeat. */
export interface ScriptSetup extends ExecutionLimits, SavedInterpreters {
  scriptDirectory: string;
}

export type ScriptSetupForm = InterpreterForm & { scriptDirectory: string };

export type ScriptStepExit = "skip" | "continue";

/** What leaving the step sends, each null for nothing. */
export interface ScriptStepSaves {
  directory: string | null;
  input: RequiredSettingsInput | null;
}

export function scriptSetupForm(saved: ScriptSetup): ScriptSetupForm {
  return { ...interpreterForm(saved), scriptDirectory: saved.scriptDirectory };
}

export function scriptStepSaves(
  exit: ScriptStepExit,
  saved: ScriptSetup,
  form: ScriptSetupForm,
): ScriptStepSaves {
  switch (exit) {
    case "skip":
      return { directory: null, input: null };
    case "continue": {
      const directory = form.scriptDirectory.trim();
      const input = requiredSettingsInput({ ...saved, ...form });
      const changed =
        input.pythonInterpreter !== (saved.pythonInterpreter || null) ||
        input.powershellInterpreter !== (saved.powershellInterpreter || null) ||
        input.batchInterpreter !== (saved.batchInterpreter || null) ||
        input.goInterpreter !== (saved.goInterpreter || null);
      return {
        directory: directory === saved.scriptDirectory ? null : directory,
        input: changed ? input : null,
      };
    }
  }
}
