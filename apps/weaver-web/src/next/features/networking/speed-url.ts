// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { SpeedTestInput } from "@/lib/networking";
import type { FailedRequest } from "@/lib/refusal";
import { fillSecrets } from "../../../lib/secret-text.ts";
import {
  secretTextRefusal,
  type SecretTextRefusal,
} from "../secrets/refusal.ts";
import type { TestForm } from "./SpeedTest";

/** The two fields a speed test's URL is typed in. */
export type SpeedUrlField = "customUrl" | "nzbUrl";

const SCHEMES: Record<SpeedUrlField, RegExp> = {
  customUrl: /^https:\/\/\S+$/i,
  nzbUrl: /^https?:\/\/\S+$/i,
};

/** Whether `url` can be asked for; a secret it names is left to the daemon. */
export const isSpeedUrl = (field: SpeedUrlField, url: string): boolean =>
  SCHEMES[field].test(fillSecrets(url.trim(), "s"));

/** A run refused for the secrets its URL names. */
export interface SpeedUrlRefusal {
  field: SpeedUrlField;
  /** The URL that was refused. */
  url: string;
  refusal: SecretTextRefusal;
}

export function speedUrlRefusal(
  input: Pick<SpeedTestInput, "bandwidth" | "usenet">,
  error: FailedRequest,
): SpeedUrlRefusal | null {
  const refusal = secretTextRefusal(error);
  if (refusal === null) return null;
  const { customUrl } = input.bandwidth ?? {};
  if (customUrl) return { field: "customUrl", url: customUrl, refusal };
  const { nzbUrl } = input.usenet ?? {};
  return nzbUrl ? { field: "nzbUrl", url: nzbUrl, refusal } : null;
}

/** The URL field a form shows, or null while it shows none. */
export function speedUrlField(
  form: Pick<TestForm, "kind" | "providerId" | "nzb">,
): SpeedUrlField | null {
  switch (form.kind) {
    case "BANDWIDTH":
      return form.providerId === "" ? "customUrl" : null;
    case "USENET":
      return form.nzb === "URL" ? "nzbUrl" : null;
    case "TORRENT":
      return null;
  }
}

/** Whether the refused URL is the one the form shows. A run asked for again can be of another. */
export const refusedInForm = (
  refused: SpeedUrlRefusal,
  form: Pick<TestForm, "kind" | "providerId" | "nzb" | "customUrl" | "nzbUrl">,
): boolean =>
  speedUrlField(form) === refused.field &&
  form[refused.field].trim() === refused.url;
