// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Login } from "./hosts.ts";
import { bandwidthInput, type LimitEdit } from "./limit.ts";
import {
  toWireCode,
  type Answer,
  type WeaverClient,
  type WireCode,
} from "./weaver.ts";

/** Every GraphQL operation used, each with the scope it needs. */

function take<T, U>(answer: Answer<T>, pick: (data: T) => U): Answer<U> {
  return answer.kind === "ok"
    ? { kind: "ok", data: pick(answer.data) }
    : answer;
}

export interface Browsing {
  enabled: boolean;
  port: number;
  listener: "OFF" | "LISTENING" | "FAILED";
  checkHost: string;
}

/** ADMIN. */
export async function readBrowsing(
  weaver: WeaverClient,
): Promise<Answer<Browsing>> {
  return take(
    await weaver.call<{ i2pBrowsing: Browsing }>(
      "query I2pBrowsing { i2pBrowsing { enabled port listener checkHost } }",
    ),
    (data) => data.i2pBrowsing,
  );
}

/** ADMIN. */
export async function newBrowsingPassword(
  weaver: WeaverClient,
): Promise<Answer<Login>> {
  return take(
    await weaver.call<{ newI2pBrowsingPassword: Login }>(
      "mutation NewI2pBrowsingPassword { newI2pBrowsingPassword { username password } }",
    ),
    (data) => data.newI2pBrowsingPassword,
  );
}

export interface QueueGlance {
  /** Everything being worked on: the summary counts no downloads alone. */
  active: number;
  queued: number;
  bytesPerSecond: number;
  /** The download limit the operator set. Null is none, 0 lets nothing in. */
  limitBps: number | null;
  paused: boolean;
  /** Epoch milliseconds. Null for a pause that is ended by hand. */
  resumeAt: number | null;
}

/** READ. */
export async function readQueue(
  weaver: WeaverClient,
): Promise<Answer<QueueGlance>> {
  return take(
    await weaver.call<{
      queueSummary: {
        activeItems: number;
        queuedItems: number;
        currentDownloadSpeed: number;
      };
      torrentRates: { downloadBps: number };
      globalQueueState: { isPaused: boolean; resumeAtEpochMs: number | null };
      networking: { bandwidth: { downloadBps: number | null } };
    }>(
      `query QueueGlance {
        queueSummary { activeItems queuedItems currentDownloadSpeed }
        torrentRates { downloadBps }
        globalQueueState { isPaused resumeAtEpochMs }
        networking { bandwidth { downloadBps } }
      }`,
    ),
    ({ queueSummary, torrentRates, globalQueueState, networking }) => ({
      active: queueSummary.activeItems,
      queued: queueSummary.queuedItems,
      bytesPerSecond:
        queueSummary.currentDownloadSpeed + torrentRates.downloadBps,
      limitBps: networking.bandwidth.downloadBps,
      paused: globalQueueState.isPaused,
      resumeAt: globalQueueState.resumeAtEpochMs,
    }),
  );
}

/** `forSecs` null: until it is resumed by hand. */
export type PauseChange =
  { kind: "pause"; forSecs: number | null } | { kind: "resume" };

/** CONTROL. */
export async function setPaused(
  weaver: WeaverClient,
  change: PauseChange,
): Promise<Answer<null>> {
  const ask = () => {
    switch (change.kind) {
      case "pause":
        return weaver.call<unknown>(
          "mutation PauseAll($secs: Int) { pauseAll(resumeAfterSecs: $secs) }",
          { secs: change.forSecs },
        );
      case "resume":
        return weaver.call<unknown>("mutation ResumeAll { resumeAll }");
    }
  };
  return take(await ask(), () => null);
}

/** CONTROL. */
export async function setDownloadLimit(
  weaver: WeaverClient,
  edit: LimitEdit,
): Promise<Answer<null>> {
  return take(
    await weaver.call<unknown>(
      `mutation SetBandwidth($input: BandwidthInput!) {
        setBandwidth(input: $input) { downloadBps }
      }`,
      { input: bandwidthInput(edit) },
    ),
    () => null,
  );
}

/** READ. The state of each of `ids` in the queue or in history, as sent. */
export async function readItemStates(
  weaver: WeaverClient,
  ids: number[],
): Promise<Answer<Map<number, unknown>>> {
  return take(
    await weaver.call<
      Record<"queueItems" | "historyItems", { id: number; state: unknown }[]>
    >(
      `query ItemStates($ids: [Int!]!, $first: Int!) {
        queueItems(filter: { itemIds: $ids }, first: $first) { id state }
        historyItems(filter: { itemIds: $ids }, first: $first) { id state }
      }`,
      { ids, first: ids.length },
    ),
    // One that left the queue meanwhile is in both: how it ended counts.
    ({ queueItems, historyItems }) =>
      new Map(
        [...queueItems, ...historyItems].map(({ id, state }) => [id, state]),
      ),
  );
}

/** CONTROL. */
export async function readCategories(
  weaver: WeaverClient,
): Promise<Answer<string[]>> {
  return take(
    await weaver.call<{ categories: { name: string }[] }>(
      "query Categories { categories { name } }",
    ),
    (data) => data.categories.map(({ name }) => name),
  );
}

const SUBMIT_TIMEOUT_MS = 120_000;

export interface AddedTorrent {
  status: "ACCEPTED" | "IDEMPOTENT_REPLAY" | "DUPLICATE";
  /** Its id is its job's, as the queue and history have it. */
  torrent: { id: number; name: string };
}

export type TorrentSource = { magnet: string } | { metainfoBase64: string };

/** CONTROL. */
export async function submitTorrent(
  weaver: WeaverClient,
  input: { source: TorrentSource; category?: string; paused: boolean },
): Promise<Answer<AddedTorrent>> {
  return take(
    await weaver.call<{ submitTorrent: AddedTorrent }>(
      `mutation SubmitTorrent($input: SubmitTorrentInput!) {
        submitTorrent(input: $input) { status torrent { id name } }
      }`,
      { input },
      SUBMIT_TIMEOUT_MS,
    ),
    (data) => data.submitTorrent,
  );
}

export type SubmittedNzb =
  | { kind: "accepted"; id: number | null; name: string | null }
  | { kind: "refused"; name: string | null; code: WireCode };

/** CONTROL. */
export async function submitNzb(
  weaver: WeaverClient,
  input: { nzbBase64: string; filename: string; category?: string },
): Promise<Answer<SubmittedNzb>> {
  return take(
    await weaver.call<{
      submitNzb: {
        accepted: boolean;
        jobId: number | null;
        errorCode: string | null;
        item: { name: string } | null;
      };
    }>(
      `mutation SubmitNzb($input: SubmitNzbInput!) {
        submitNzb(input: $input) { accepted jobId errorCode item { name } }
      }`,
      { input },
      SUBMIT_TIMEOUT_MS,
    ),
    ({ submitNzb: { accepted, jobId, errorCode, item } }) => {
      const name = item?.name ?? null;
      return accepted
        ? { kind: "accepted", id: jobId, name }
        : { kind: "refused", name, code: toWireCode(errorCode) };
    },
  );
}
