// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { EDGE_TO_EDGE_VIEWPORT, isIosAppAgent } from "../src/lib/ios-app.ts";

const WEBVIEW =
  "Mozilla/5.0 (iPhone; CPU iPhone OS 18_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148";

test("the iOS app is known by the suffix it adds to the user agent, and only by that", () => {
  assert.equal(isIosAppAgent(`${WEBVIEW} WeaverIOS/1`), true);
  assert.equal(isIosAppAgent(WEBVIEW), false);
  // Anywhere but the end, another version, or the Android app is not it.
  assert.equal(isIosAppAgent(`${WEBVIEW} WeaverIOS/1 Extra`), false);
  assert.equal(isIosAppAgent(`${WEBVIEW} WeaverIOS/2`), false);
  assert.equal(isIosAppAgent(`${WEBVIEW}WeaverIOS/1`), false);
  assert.equal(isIosAppAgent(`${WEBVIEW} WeaverAndroid/1 (phone)`), false);
});

test("the app's page keeps its width and scale and reaches every edge", () => {
  assert.equal(
    EDGE_TO_EDGE_VIEWPORT,
    "width=device-width, initial-scale=1.0, viewport-fit=cover",
  );
});
