// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Where a posting job stands, as the server names it. */
export type PostingJobStatus =
  | "QUEUED"
  | "PREPARING"
  | "POSTING"
  | "CHECKING"
  | "PAUSED"
  | "HELD"
  | "POSTED"
  | "FAILED"
  | "CANCELLED";

export const POSTING_STATUSES: readonly PostingJobStatus[] = [
  "QUEUED",
  "PREPARING",
  "POSTING",
  "CHECKING",
  "PAUSED",
  "HELD",
  "POSTED",
  "FAILED",
  "CANCELLED",
];

/** How many jobs the list reads at a time. */
export const POSTING_PAGE_SIZE = 50;

/** A job that will not change again on its own. */
export function postingSettled(status: PostingJobStatus): boolean {
  return status === "POSTED" || status === "FAILED" || status === "CANCELLED";
}

/** Pause is taken by a job that is waiting, held or running. */
export function postingPausable(status: PostingJobStatus): boolean {
  return (
    status === "QUEUED" ||
    status === "HELD" ||
    status === "PREPARING" ||
    status === "POSTING" ||
    status === "CHECKING"
  );
}

/** Resume is taken by a paused or held job. */
export function postingResumable(status: PostingJobStatus): boolean {
  return status === "PAUSED" || status === "HELD";
}

/** Cancel is taken by any job not settled. */
export function postingCancellable(status: PostingJobStatus): boolean {
  return !postingSettled(status);
}

/** Remove is taken by a job settled, paused, queued or held. */
export function postingRemovable(status: PostingJobStatus): boolean {
  return (
    postingSettled(status) ||
    status === "PAUSED" ||
    status === "QUEUED" ||
    status === "HELD"
  );
}

export type PostingObfuscation = "NONE" | "NAMES" | "FULL";
export type PostingRecovery = "NONE" | "PAR_2" | "PAR_3" | "PAR_2_AND_PAR_3";
export type PostingPackaging = "DIRECT" | "SEVEN_Z";
export type PostingCodec = "STORE" | "LZMA_2" | "ZSTD";
export type PostingLayer = "JOB" | "PROFILE" | "DEFAULTS" | "BUILT_IN";

/** One layer of posting settings; a null field is not set by the layer. */
export interface PostingSettingsLayer {
  groups: string[] | null;
  from: string | null;
  domain: string | null;
  obfuscation: PostingObfuscation | null;
  articleBytes: number | null;
  lineLength: number | null;
  check: boolean | null;
  checkDelayMs: number | null;
  recovery: PostingRecovery | null;
  packaging: PostingPackaging | null;
  codec: PostingCodec | null;
  level: number | null;
  solid: boolean | null;
  laneCount: number | null;
  rejectedRetries: number | null;
  rejectedReposts: number | null;
  checkTries: number | null;
  recheckDelayMs: number | null;
  missingReposts: number | null;
  resends: number | null;
  busyRetryMs: number | null;
}

/** The fields the form offers, in the order it shows them. */
export const POSTING_FIELDS = [
  "groups",
  "from",
  "domain",
  "obfuscation",
  "articleBytes",
  "lineLength",
  "check",
  "checkDelayMs",
  "recovery",
  "packaging",
  "codec",
  "level",
  "solid",
  "laneCount",
] as const satisfies readonly (keyof PostingSettingsLayer)[];

export type PostingField = (typeof POSTING_FIELDS)[number];

/**
 * Every field of a layer: the form's, then the retry and check tunings the
 * form does not offer. A layer is saved whole, so these are read and sent
 * back unchanged, never dropped by a save from the web.
 */
export const LAYER_FIELDS = [
  ...POSTING_FIELDS,
  "rejectedRetries",
  "rejectedReposts",
  "checkTries",
  "recheckDelayMs",
  "missingReposts",
  "resends",
  "busyRetryMs",
] as const satisfies readonly (keyof PostingSettingsLayer)[];

type LayerField = (typeof LAYER_FIELDS)[number];

export const EMPTY_LAYER: PostingSettingsLayer = {
  groups: null,
  from: null,
  domain: null,
  obfuscation: null,
  articleBytes: null,
  lineLength: null,
  check: null,
  checkDelayMs: null,
  recovery: null,
  packaging: null,
  codec: null,
  level: null,
  solid: null,
  laneCount: null,
  rejectedRetries: null,
  rejectedReposts: null,
  checkTries: null,
  recheckDelayMs: null,
  missingReposts: null,
  resends: null,
  busyRetryMs: null,
};

/** A layer as read, with any field the read left out taken as not set. */
export function layerOf(
  read: Partial<PostingSettingsLayer> | null | undefined,
): PostingSettingsLayer {
  const layer = { ...EMPTY_LAYER };
  if (!read) return layer;
  for (const field of LAYER_FIELDS) {
    const value = read[field];
    if (value !== undefined && value !== null) {
      (layer as Record<LayerField, unknown>)[field] = value;
    }
  }
  return layer;
}

const set = (value: unknown) =>
  value !== null && !(Array.isArray(value) && value.length === 0);

/**
 * The layer a field's value comes from: the job's own override, else the
 * profile it names, else the saved defaults, else Weaver's built-in value.
 */
export function fieldLayer(
  field: PostingField,
  job: PostingSettingsLayer,
  profile: PostingSettingsLayer | null,
  defaults: PostingSettingsLayer | null,
): PostingLayer {
  if (set(job[field])) return "JOB";
  if (profile && set(profile[field])) return "PROFILE";
  if (defaults && set(defaults[field])) return "DEFAULTS";
  return "BUILT_IN";
}

/** The value a field takes from the layers under the job's own, null when only the built-in value holds. */
export function inheritedValue<F extends PostingField>(
  field: F,
  profile: PostingSettingsLayer | null,
  defaults: PostingSettingsLayer | null,
): PostingSettingsLayer[F] | null {
  if (profile && set(profile[field])) return profile[field];
  if (defaults && set(defaults[field])) return defaults[field];
  return null;
}

/**
 * The first run: neither groups nor a From is set by any layer, so a job
 * would be refused until both are given.
 */
export function needsFirstRun(
  defaults: PostingSettingsLayer | null,
  profiles: readonly PostingSettingsLayer[],
): boolean {
  const layers = [defaults, ...profiles].filter(
    (layer): layer is PostingSettingsLayer => layer !== null,
  );
  return !layers.some((layer) => set(layer.groups) && set(layer.from));
}

/** A layer as the settings input takes it: only the fields it sets. */
export function layerInput(
  layer: PostingSettingsLayer,
): Partial<PostingSettingsLayer> {
  const input: Partial<PostingSettingsLayer> = {};
  for (const field of LAYER_FIELDS) {
    const value = layer[field];
    if (set(value)) {
      (input as Record<LayerField, unknown>)[field] = value;
    }
  }
  return input;
}

/** Newsgroups as typed: comma or space separated, blanks dropped. */
export function parseGroups(text: string): string[] {
  return text
    .split(/[\s,]+/)
    .map((group) => group.trim())
    .filter((group) => group.length > 0);
}

/** A new job as the form holds it. */
export interface PostingJobDraft {
  name: string;
  baseDir: string;
  inputs: string[];
  profile: string | null;
  overrides: PostingSettingsLayer;
}

/** The job input the plan and the create take. */
export function jobInput(draft: PostingJobDraft) {
  const overrides = layerInput(draft.overrides);
  return {
    name: draft.name.trim(),
    baseDir: draft.baseDir.trim(),
    inputs: draft.inputs,
    ...(draft.profile ? { profile: draft.profile } : {}),
    ...(Object.keys(overrides).length > 0 ? { overrides } : {}),
  };
}

/** Whether the draft names enough to plan or start: a name, a base folder and an input. */
export function draftReady(draft: PostingJobDraft): boolean {
  return (
    draft.name.trim() !== "" &&
    draft.baseDir.trim() !== "" &&
    draft.inputs.length > 0
  );
}

/** The path the posted NZB downloads from. */
export function postingNzbPath(id: number): string {
  return `api/posting/jobs/${id}/nzb`;
}

/**
 * What a server connection test tried, as a key: the server's fields, and
 * the posting fields too when it left by the posting route. A result
 * stands only while the editor's fields give the same key.
 */
export function connectionTestKey(
  server: unknown,
  posting: unknown,
  postingRoute: boolean,
): string {
  return JSON.stringify(postingRoute ? { server, posting } : { server });
}
