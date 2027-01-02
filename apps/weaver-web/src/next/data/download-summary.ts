// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { knownLabel } from "../i18n/labels.ts";

/**
 * How a finished job's download went, as the job page shows it: the archives
 * as a nested list, and where an archive's password came from.
 */

export type ArchivePasswordOrigin =
  | "EXPLICIT"
  | "INTEGRATION"
  | "DNZB_HEADER"
  | "NZB_META"
  | "FILENAME_CONVENTION"
  | "SETTINGS"
  | "PASSWORD_FILE";

export interface DownloadNodeData {
  id: number;
  parentId: number | null;
  kind: DownloadKind;
  name: string | null;
  volumes: number;
  extracted: boolean;
  givenUp: boolean;
  reason: GiveUpReason | null;
  encrypted: boolean;
  encryptedHeaders: boolean;
  passwordNeeded: boolean;
  /** A newer server may name an origin this page does not know. */
  passwordOrigin: ArchivePasswordOrigin | (string & {}) | null;
}

export interface DownloadRecoverySetData {
  blocksReachable: number;
  damagedSlices: number;
  outcome: DownloadOutcome | null;
  slicesRepaired: number;
}

export interface DownloadRecoveryData {
  kind: DownloadKind;
  outcome: DownloadOutcome | null;
  sets: DownloadRecoverySetData[];
  setCount: number;
}

export interface DownloadPostData {
  files: number;
  articles: number;
  missingArticles: number;
  failedArticles: number;
  oldestPost: number | null;
  newestPost: number | null;
  groups: number;
}

export interface DownloadSummaryData {
  layout: "PLAIN" | "ARCHIVE" | "MIXED" | null;
  nodes: DownloadNodeData[];
  nodeCount: number;
  maxDepth: number;
  recovery: DownloadRecoveryData[];
  recoveryCount: number;
  post: DownloadPostData;
}

/** The three places a password can come from, as the page names them. */
export type PasswordOriginGroup = "nzb" | "api" | "list";

const ORIGIN_GROUP: Record<ArchivePasswordOrigin, PasswordOriginGroup> = {
  NZB_META: "nzb",
  FILENAME_CONVENTION: "nzb",
  DNZB_HEADER: "nzb",
  EXPLICIT: "api",
  INTEGRATION: "api",
  SETTINGS: "list",
  PASSWORD_FILE: "list",
};

function isPasswordOrigin(
  origin: string | null | undefined,
): origin is ArchivePasswordOrigin {
  return typeof origin === "string" && Object.hasOwn(ORIGIN_GROUP, origin);
}

export function passwordOriginGroup(
  origin: string | null | undefined,
): PasswordOriginGroup | null {
  return isPasswordOrigin(origin) ? ORIGIN_GROUP[origin] : null;
}

/**
 * What a node says about its password: where the one that opened it came
 * from; that one opened it from a source this page cannot name; that one
 * is needed; or nothing.
 */
export type NodePassword =
  | { state: "origin"; group: PasswordOriginGroup }
  | { state: "opened" }
  | { state: "needed" }
  | null;

export function nodePassword(node: DownloadNodeData): NodePassword {
  if (node.passwordOrigin) {
    const group = passwordOriginGroup(node.passwordOrigin);
    return group ? { state: "origin", group } : { state: "opened" };
  }
  return node.passwordNeeded ? { state: "needed" } : null;
}

/** A node of the tree and the nodes under it, siblings by id. */
export interface DownloadTreeNode {
  node: DownloadNodeData;
  children: DownloadTreeNode[];
}

/**
 * The nodes as a nested tree: each under its parent, siblings by id. A node
 * whose parent is not in the list is a root. Every node appears exactly once:
 * one whose parents only lead back round to it (a loop, which a sound summary
 * never holds) is shown as a root too, where the loop is first met.
 */
export function downloadTree(
  nodes: readonly DownloadNodeData[],
): DownloadTreeNode[] {
  const listed = new Set(nodes.map((node) => node.id));
  const children = new Map<number | null, DownloadNodeData[]>();
  for (const node of nodes) {
    const parent =
      node.parentId !== null && listed.has(node.parentId)
        ? node.parentId
        : null;
    const siblings = children.get(parent);
    if (siblings) siblings.push(node);
    else children.set(parent, [node]);
  }
  for (const siblings of children.values())
    siblings.sort((a, b) => a.id - b.id);

  const placed = new Set<number>();
  const grow = (node: DownloadNodeData): DownloadTreeNode => {
    placed.add(node.id);
    const branch: DownloadTreeNode = { node, children: [] };
    // Iterative, so a deep tree does not run the stack out.
    const pending: DownloadTreeNode[] = [branch];
    while (pending.length > 0) {
      const at = pending.pop()!;
      for (const child of children.get(at.node.id) ?? []) {
        if (placed.has(child.id)) continue;
        placed.add(child.id);
        const grown: DownloadTreeNode = { node: child, children: [] };
        at.children.push(grown);
        pending.push(grown);
      }
    }
    return branch;
  };

  const roots = (children.get(null) ?? []).map(grow);
  for (const node of [...nodes].sort((a, b) => a.id - b.id)) {
    if (!placed.has(node.id)) roots.push(grow(node));
  }
  return roots;
}

/** What a node of the tree is, or what a recovery was made from. */
export type DownloadKind =
  | "RAR_STORE"
  | "SEVEN_ZIP_STORE"
  | "ZIP"
  | "TAR"
  | "XZ"
  | "GZIP"
  | "BZIP2"
  | "ZSTD"
  | "BROTLI"
  | "DEFLATE"
  | "SPLIT"
  | "RAR_ENGINE"
  | "SEVEN_ZIP_ENGINE"
  | "ZIP_ENGINE"
  | "PAR2"
  | "PAR3"
  | "SFV"
  | "RAR_RECOVERY"
  | "RAR_RECORD"
  | "UNKNOWN";

/** What came of a recovery. */
export type DownloadOutcome =
  "CLEAN" | "REPAIRED" | "IMPOSSIBLE" | "WAITING" | "UNREAD" | "UNKNOWN";

/** Why a node gave up. */
export type GiveUpReason =
  | "COMPRESSED"
  | "TAIL_UNREACHABLE"
  | "ENCRYPTED_HEADER"
  | "ENCRYPTED"
  | "UNBOUNDED_ENTRY"
  | "NOT_A_FILE"
  | "UNREPAIRABLE"
  | "FIRST_BYTES_LOST"
  | "HOLDS_BREACHED"
  | "UNSUPPORTED"
  | "UNMAPPED"
  | "UNFOUND"
  | "TOO_DEEP"
  | "INVALID_ARCHIVE"
  | "SCATTERED"
  | "TOO_LARGE"
  | "OVER_MACHINE"
  | "PACKED"
  | "TOO_MANY"
  | "UNKNOWN";

const KIND_LABELS: Record<Exclude<DownloadKind, "UNKNOWN">, string> = {
  RAR_STORE: "next.download.kind.rar_store",
  SEVEN_ZIP_STORE: "next.download.kind.sevenz_store",
  ZIP: "next.download.kind.zip",
  TAR: "next.download.kind.tar",
  XZ: "next.download.kind.stream_xz",
  GZIP: "next.download.kind.stream_gz",
  BZIP2: "next.download.kind.stream_bzip2",
  ZSTD: "next.download.kind.stream_zstd",
  BROTLI: "next.download.kind.stream_brotli",
  DEFLATE: "next.download.kind.stream_deflate",
  SPLIT: "next.download.kind.split",
  RAR_ENGINE: "next.download.kind.rar_engine",
  SEVEN_ZIP_ENGINE: "next.download.kind.sevenz_engine",
  ZIP_ENGINE: "next.download.kind.zip_engine",
  PAR2: "next.download.kind.par2",
  PAR3: "next.download.kind.par3",
  SFV: "next.download.kind.sfv",
  RAR_RECOVERY: "next.download.kind.rar_recovery",
  RAR_RECORD: "next.download.kind.rar_record",
};

const OUTCOME_LABELS: Record<Exclude<DownloadOutcome, "UNKNOWN">, string> = {
  CLEAN: "next.download.outcome.clean",
  REPAIRED: "next.download.outcome.repaired",
  IMPOSSIBLE: "next.download.outcome.impossible",
  WAITING: "next.download.outcome.waiting",
  UNREAD: "next.download.outcome.unread",
};

/** A reason a later version gave is told as unknown. */
const REASON_LABELS: Record<Exclude<GiveUpReason, "UNKNOWN">, string> = {
  COMPRESSED: "next.download.reason.compressed",
  TAIL_UNREACHABLE: "next.download.reason.tail_unreachable",
  ENCRYPTED_HEADER: "next.download.reason.encrypted_header",
  ENCRYPTED: "next.download.reason.encrypted",
  UNBOUNDED_ENTRY: "next.download.reason.unbounded_entry",
  NOT_A_FILE: "next.download.reason.not_a_file",
  UNREPAIRABLE: "next.download.reason.unrepairable",
  FIRST_BYTES_LOST: "next.download.reason.first_bytes_lost",
  HOLDS_BREACHED: "next.download.reason.holds_breached",
  UNSUPPORTED: "next.download.reason.unsupported",
  UNMAPPED: "next.download.reason.unmapped",
  TOO_DEEP: "next.download.reason.too_deep",
  INVALID_ARCHIVE: "next.download.reason.invalid_archive",
  TOO_LARGE: "next.download.reason.too_large",
  OVER_MACHINE: "next.download.reason.over_machine",
  UNFOUND: "next.download.reason.unfound",
  SCATTERED: "next.download.reason.scattered",
  PACKED: "next.download.reason.packed",
  TOO_MANY: "next.download.reason.too_many",
};

export const downloadKindLabel = (t: Translate, kind: DownloadKind) =>
  knownLabel(t, KIND_LABELS, kind);
export const downloadOutcomeLabel = (t: Translate, outcome: DownloadOutcome) =>
  knownLabel(t, OUTCOME_LABELS, outcome);
export const giveUpReasonLabel = (t: Translate, reason: GiveUpReason) =>
  knownLabel(t, REASON_LABELS, reason);

/** A flat download is one with no archive in it: it shows no tree. */
export function showsTree(summary: DownloadSummaryData): boolean {
  return summary.nodes.length > 0;
}

/** What the panel shows: the summary, or why there is none. */
export type DownloadPanelState = "queued" | "unrecorded" | "summary";

export function downloadPanelState(
  inQueue: boolean,
  summary: DownloadSummaryData | null | undefined,
): DownloadPanelState {
  if (inQueue) return "queued";
  return summary ? "summary" : "unrecorded";
}
