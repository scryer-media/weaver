// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { APIRequestContext } from "@playwright/test";
import { expect } from "../../helpers";
import { RSS_FIXTURE, feedCount } from "../schedules";

/**
 * The receiver a webhook sends to: the RSS fixture answers 200 to a request
 * of any method for a counted path, and tallies it. It keeps no body and no
 * header.
 */
export const receiverAddress = (key: string) => `${RSS_FIXTURE}/counted/${key}.xml`;

/** How many requests have reached the receiver for `key`. */
export const receivedCount = (request: APIRequestContext, key: string) => feedCount(request, key);

/** That `count` requests, and no more, have reached the receiver for `key`. */
export async function expectReceived(request: APIRequestContext, key: string, count: number): Promise<void> {
  expect(await receivedCount(request, key), `requests received for ${key}`).toBe(count);
}
