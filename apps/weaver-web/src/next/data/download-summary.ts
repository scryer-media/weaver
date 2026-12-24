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

const ORIGIN_GROUP: Record<string, PasswordOriginGroup | undefined> = {
  NZB_META: "nzb",
  FILENAME_CONVENTION: "nzb",
  DNZB_HEADER: "nzb",
  EXPLICIT: "api",
  INTEGRATION: "api",
  SETTINGS: "list",
  PASSWORD_FILE: "list",
};

export function passwordOriginGroup(
  origin: string | null | undefined,
): PasswordOriginGroup | null {
  return origin ? (ORIGIN_GROUP[origin] ?? null) : null;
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
  | "rar_store"
  | "sevenz_store"
  | "zip"
  | "tar"
  | "stream_xz"
  | "stream_gz"
  | "stream_bzip2"
  | "stream_zstd"
  | "stream_brotli"
  | "stream_deflate"
  | "split"
  | "rar_engine"
  | "sevenz_engine"
  | "zip_engine"
  | "par2"
  | "par3"
  | "sfv"
  | "rar_recovery"
  | "rar_record";

/** What came of a recovery. */
export type DownloadOutcome =
  "clean" | "repaired" | "impossible" | "waiting" | "unread";

/** Why a node gave up. */
export type GiveUpReason =
  | "compressed"
  | "tail_unreachable"
  | "encrypted_header"
  | "encrypted"
  | "unbounded_entry"
  | "not_a_file"
  | "unrepairable"
  | "first_bytes_lost"
  | "holds_breached"
  | "unsupported"
  | "unmapped"
  | "too_deep"
  | "invalid_archive"
  | "too_large"
  | "over_machine";

const KIND_LABELS: Record<DownloadKind, string> = {
  rar_store: "next.download.kind.rar_store",
  sevenz_store: "next.download.kind.sevenz_store",
  zip: "next.download.kind.zip",
  tar: "next.download.kind.tar",
  stream_xz: "next.download.kind.stream_xz",
  stream_gz: "next.download.kind.stream_gz",
  stream_bzip2: "next.download.kind.stream_bzip2",
  stream_zstd: "next.download.kind.stream_zstd",
  stream_brotli: "next.download.kind.stream_brotli",
  stream_deflate: "next.download.kind.stream_deflate",
  split: "next.download.kind.split",
  rar_engine: "next.download.kind.rar_engine",
  sevenz_engine: "next.download.kind.sevenz_engine",
  zip_engine: "next.download.kind.zip_engine",
  par2: "next.download.kind.par2",
  par3: "next.download.kind.par3",
  sfv: "next.download.kind.sfv",
  rar_recovery: "next.download.kind.rar_recovery",
  rar_record: "next.download.kind.rar_record",
};

const OUTCOME_LABELS: Record<DownloadOutcome, string> = {
  clean: "next.download.outcome.clean",
  repaired: "next.download.outcome.repaired",
  impossible: "next.download.outcome.impossible",
  waiting: "next.download.outcome.waiting",
  unread: "next.download.outcome.unread",
};

const REASON_LABELS: Record<GiveUpReason, string> = {
  compressed: "next.download.reason.compressed",
  tail_unreachable: "next.download.reason.tail_unreachable",
  encrypted_header: "next.download.reason.encrypted_header",
  encrypted: "next.download.reason.encrypted",
  unbounded_entry: "next.download.reason.unbounded_entry",
  not_a_file: "next.download.reason.not_a_file",
  unrepairable: "next.download.reason.unrepairable",
  first_bytes_lost: "next.download.reason.first_bytes_lost",
  holds_breached: "next.download.reason.holds_breached",
  unsupported: "next.download.reason.unsupported",
  unmapped: "next.download.reason.unmapped",
  too_deep: "next.download.reason.too_deep",
  invalid_archive: "next.download.reason.invalid_archive",
  too_large: "next.download.reason.too_large",
  over_machine: "next.download.reason.over_machine",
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
