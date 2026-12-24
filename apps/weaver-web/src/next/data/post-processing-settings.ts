// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The part of the script settings every save has to carry whole. */

/** The daemon runs between 1 and 128 scripts at once. */
export const CONCURRENCY_MAX = 128;

export type InterpreterId =
  | "pythonInterpreter"
  | "powershellInterpreter"
  | "batchInterpreter"
  | "goInterpreter";

/** Each interpreter's path as typed, empty for none. */
export type InterpreterForm = Record<InterpreterId, string>;

export type SavedInterpreters = { [Id in InterpreterId]?: string | null };

export interface ExecutionLimits {
  executionEnabled: boolean;
  concurrency: number;
  terminationGraceSeconds: number;
}

export function interpreterForm(saved: SavedInterpreters): InterpreterForm {
  return {
    pythonInterpreter: saved.pythonInterpreter ?? "",
    powershellInterpreter: saved.powershellInterpreter ?? "",
    batchInterpreter: saved.batchInterpreter ?? "",
    goInterpreter: saved.goInterpreter ?? "",
  };
}

/**
 * What a save must always send. The daemon requires the limits and clears an
 * interpreter that is left out; every other setting left out keeps its value.
 */
export function requiredSettingsInput(
  values: ExecutionLimits & InterpreterForm,
) {
  return {
    executionEnabled: values.executionEnabled,
    concurrency: Math.min(
      CONCURRENCY_MAX,
      Math.max(1, Math.round(values.concurrency || 1)),
    ),
    terminationGraceSeconds: Math.max(
      0,
      Math.round(values.terminationGraceSeconds || 0),
    ),
    pythonInterpreter: values.pythonInterpreter.trim() || null,
    powershellInterpreter: values.powershellInterpreter.trim() || null,
    batchInterpreter: values.batchInterpreter.trim() || null,
    goInterpreter: values.goInterpreter.trim() || null,
  };
}

export type RequiredSettingsInput = ReturnType<typeof requiredSettingsInput>;
