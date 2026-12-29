// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Login } from "./hosts.ts";
import type { Answer, WeaverClient } from "./weaver.ts";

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
  paused: boolean;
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
      globalQueueState: { isPaused: boolean };
    }>(
      `query QueueGlance {
        queueSummary { activeItems queuedItems currentDownloadSpeed }
        torrentRates { downloadBps }
        globalQueueState { isPaused }
      }`,
    ),
    ({ queueSummary, torrentRates, globalQueueState }) => ({
      active: queueSummary.activeItems,
      queued: queueSummary.queuedItems,
      bytesPerSecond:
        queueSummary.currentDownloadSpeed + torrentRates.downloadBps,
      paused: globalQueueState.isPaused,
    }),
  );
}

/** CONTROL. */
export async function setPaused(
  weaver: WeaverClient,
  paused: boolean,
): Promise<Answer<null>> {
  return take(
    await weaver.call<unknown>(
      paused
        ? "mutation PauseAll { pauseAll }"
        : "mutation ResumeAll { resumeAll }",
    ),
    () => null,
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
  torrent: { name: string };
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
        submitTorrent(input: $input) { status torrent { name } }
      }`,
      { input },
      SUBMIT_TIMEOUT_MS,
    ),
    (data) => data.submitTorrent,
  );
}

export interface SubmittedNzb {
  accepted: boolean;
  /** Shown when there is no code, and never decided on. */
  status: string;
  errorCode: string | null;
  item: { name: string } | null;
}

/** CONTROL. */
export async function submitNzb(
  weaver: WeaverClient,
  input: { nzbBase64: string; filename: string; category?: string },
): Promise<Answer<SubmittedNzb>> {
  return take(
    await weaver.call<{ submitNzb: SubmittedNzb }>(
      `mutation SubmitNzb($input: SubmitNzbInput!) {
        submitNzb(input: $input) { accepted status errorCode item { name } }
      }`,
      { input },
      SUBMIT_TIMEOUT_MS,
    ),
    (data) => data.submitNzb,
  );
}
