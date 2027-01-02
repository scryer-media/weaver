// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

const NORMAL_START = "Restart Weaver the way you normally start it.";

/** What to do instead, for each reason the server does not restart itself. */
const INSTEAD = {
  DISABLED_BY_OPERATOR: `Restarting from the UI is disabled by WEAVER_UI_RESTART in this deployment's environment. ${NORMAL_START}`,
  DOCKER_CONTAINER:
    "Weaver is running in a Docker container, where the container runtime decides restarts. Restart the container instead.",
  CONTAINER:
    "Weaver is running in a container, where the container runtime decides restarts. Restart the container instead.",
  NO_EXECUTABLE:
    "Weaver cannot find its own program file, so it cannot start itself again. Restart it the way you normally start it.",
  UNKNOWN_SYSTEM:
    "Weaver does not know how to restart itself on this operating system. Restart it the way you normally start it.",
} as const;

/** Why the server does not restart itself, as GraphQL and the setup answer name it. */
export type RestartRefusal = keyof typeof INSTEAD;

/** What to do instead of a restart from here; one this build has no words for reads as any other. */
export function restartInstead(refusal: RestartRefusal): string {
  return Object.hasOwn(INSTEAD, refusal) ? INSTEAD[refusal] : NORMAL_START;
}
