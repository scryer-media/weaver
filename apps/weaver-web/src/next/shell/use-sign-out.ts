// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { authHeaders } from "@/graphql/client";
import { signOut } from "@/lib/logout";

/** Signs out; `failed` holds a refusal until the next try. */
export function useSignOut() {
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState(false);
  const run = () => {
    setBusy(true);
    setFailed(false);
    // Success leaves the page for the sign-in screen; only a refusal returns here.
    signOut(document.baseURI, fetch, undefined, authHeaders()).catch(() => {
      setBusy(false);
      setFailed(true);
    });
  };
  return { busy, failed, run };
}
