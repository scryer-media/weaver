// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { APIRequestContext } from "@playwright/test";

import { graphql } from "../../helpers";

/**
 * Sanctioned cleanup for the archive upload test: cancels the jobs the Add
 * dialog created, by the ids its submit answered with.
 */
export async function cancelArchiveJobs(request: APIRequestContext, ids: number[]): Promise<void> {
  if (ids.length === 0) return;
  const result = await graphql<{ cancelJobs: Array<{ id: number; cancelled: boolean }> }>(
    request,
    "mutation WeaverE2EArchiveJobsCancel($ids: [Int!]!) { cancelJobs(ids: $ids) { id cancelled } }",
    { ids },
  );
  const left = result.cancelJobs.filter((job) => !job.cancelled).map((job) => job.id);
  if (left.length > 0) throw new Error(`failed to cancel archive upload jobs ${left.join(", ")}`);
}
