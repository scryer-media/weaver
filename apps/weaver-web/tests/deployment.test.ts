// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  deploymentFrom,
  isContainerDeployment,
  operatingSystemFrom,
} from "../src/lib/deployment.ts";

test("a deployment is read in either spelling, and an unknown one is none", () => {
  assert.equal(deploymentFrom("docker"), "docker");
  assert.equal(deploymentFrom("CONTAINER"), "container");
  assert.equal(deploymentFrom("NATIVE"), "native");
  for (const value of ["", "podman", null, undefined, 3]) {
    assert.equal(deploymentFrom(value), null);
  }
});

test("only a container runtime decides network exposure", () => {
  assert.equal(isContainerDeployment("docker"), true);
  assert.equal(isContainerDeployment("container"), true);
  for (const value of ["native", null, undefined] as const) {
    assert.equal(isContainerDeployment(value), false);
  }
});

test("an operating system is read in either spelling, and unknown is none", () => {
  assert.equal(operatingSystemFrom("MACOS"), "macos");
  assert.equal(operatingSystemFrom("linux"), "linux");
  assert.equal(operatingSystemFrom("unknown"), null);
});
