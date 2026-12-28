// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import {
  NextDataContext,
  useDnsProfileReads,
  type NextData,
} from "../../data/next-data";

/** The DNS profile reads the proxy and route editors take from the interface's data, which the setup runs without. */
export function DnsProfiles({ children }: { children: ReactNode }) {
  const reads = useDnsProfileReads();
  return (
    <NextDataContext.Provider value={reads as NextData}>
      {children}
    </NextDataContext.Provider>
  );
}
