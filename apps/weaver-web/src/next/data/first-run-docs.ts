// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { FirstRunStep } from "./first-run-steps.ts";

const DOCS = "https://www.scryer.media/weaver/docs/";

/** The documentation page each step of the setup is about, under `DOCS`; none for the last. */
const PAGES: Record<FirstRunStep, string | null> = {
  interests: "",
  import: "guides/migration/",
  network: "guides/advanced-networking/",
  networkConnection: "guides/advanced-networking/#proxy-types",
  networkDns: "guides/dns/",
  networkRoutes: "guides/advanced-networking/#how-a-route-works",
  networkOverview: "guides/advanced-networking/#the-overview-page",
  provider: "guides/servers/",
  trackers: "guides/private-trackers/",
  trackerSetup: "guides/private-trackers/",
  folders: "guides/storage-layout/",
  torrentImport: "guides/migration/",
  performance: "concepts/pipeline-and-storage/",
  scripts: "guides/scripts/",
  done: null,
};

/** Where to read more about `step`, or null where there is nothing to. */
export function firstRunDoc(step: FirstRunStep): string | null {
  const page = PAGES[step];
  return page === null ? null : `${DOCS}${page}`;
}
