// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { FailedRequest } from "@/lib/refusal";
import { secretTextProblem, secretTextRefusal } from "../secrets/refusal.ts";

/** The errors an answer read straight from the endpoint carries. */
export interface AnswerErrors {
  errors?: readonly {
    message: string;
    extensions?: FailedRequest["graphQLErrors"][number]["extensions"];
  }[];
}

/**
 * Why the daemon refused a request, or null when it did not: the words of the
 * reason it names, else its own sentence.
 */
export function answerFailure(
  t: Translate,
  answer: AnswerErrors | undefined,
): string | null {
  const error = answer?.errors?.find(({ message }) => message);
  if (error === undefined) return null;
  const refusal = secretTextRefusal({
    message: error.message,
    graphQLErrors: [error],
  });
  return refusal === null ? error.message : secretTextProblem(t, refusal).text;
}
