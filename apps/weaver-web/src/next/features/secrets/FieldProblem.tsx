// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** What a refused save said of one field. */
export interface FieldProblem {
  /** What it is refused for, as the daemon codes it; only marked on the field. */
  code: string;
  text: string;
}

/** What was refused, under the field at fault. */
export function FieldProblemText({
  problem,
}: {
  problem: FieldProblem | null;
}) {
  return problem === null ? null : (
    <span
      role="alert"
      data-problem={problem.code}
      className="text-[12px] leading-[1.45] text-wv-error-text"
    >
      {problem.text}
    </span>
  );
}
