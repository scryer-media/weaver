// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { fixtureWebhookApi } from "./fixtures.ts";
import type { WebhookApi } from "./types.ts";

/**
 * Where the webhooks screens read and write: the one place that changes when
 * the server serves webhooks, from the fixtures to its own queries and
 * mutations. `WEBHOOKS_WIRED` in `pages/settings/panel-list.ts` keeps the
 * screens out of the app until then.
 */
const FIXTURES = /* @__PURE__ */ fixtureWebhookApi();

export function useWebhookApi(): WebhookApi {
  return FIXTURES;
}
