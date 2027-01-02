// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";

import {
  restartInstead,
  type RestartRefusal,
} from "../src/lib/restart-refusal.ts";

test("each refused restart says what to do instead", () => {
  const all: Record<RestartRefusal, RegExp> = {
    DISABLED_BY_OPERATOR: /WEAVER_UI_RESTART.*Restart Weaver/,
    DOCKER_CONTAINER: /Docker container.*Restart the container/,
    CONTAINER: /in a container.*Restart the container/,
    NO_EXECUTABLE: /program file.*Restart it/,
    UNKNOWN_SYSTEM: /operating system.*Restart it/,
  };
  for (const [refusal, words] of Object.entries(all)) {
    assert.match(restartInstead(refusal as RestartRefusal), words);
  }
});

test("a reason this build does not know still says how to restart", () => {
  assert.equal(
    restartInstead("NOT_KNOWN_HERE" as RestartRefusal),
    "Restart Weaver the way you normally start it.",
  );
});
