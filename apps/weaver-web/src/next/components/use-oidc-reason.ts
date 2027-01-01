// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState } from "react";
import { useSearchParams } from "react-router";
import { takeOidcReason } from "@/lib/oidc";

/**
 * The reason a sign-in with the provider came back to this page with. It is
 * read once and then taken out of the address, so a reload does not show it
 * again. The router removes it: it keeps its own copy of the address, and
 * would put the reason back on the next change of the query.
 */
export function useOidcReason(): string | null {
  const [params, setParams] = useSearchParams();
  const { code, search } = takeOidcReason(params.toString());
  const [reason] = useState(code);
  useEffect(() => {
    if (code !== null) setParams(search, { replace: true });
  }, [code, search, setParams]);
  return reason;
}
