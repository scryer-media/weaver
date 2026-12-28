// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { lazy, Suspense, useEffect, useState, type ReactNode } from "react";
import { useMutation, useQuery } from "urql";
import {
  FINISH_FIRST_RUN_SETUP_MUTATION,
  FIRST_RUN_SETUP_QUERY,
} from "@/graphql/queries";
import { LoadingMark } from "@/lib/loading-mark";
import { isDeviceSession } from "@/lib/login-required";

const FirstRunWizard = lazy(() =>
  import("./FirstRunSetup").then((m) => ({ default: m.FirstRunWizard })),
);

interface FirstRunSetupState {
  firstRunSetup: { pending: boolean };
}

function GatePlaceholder() {
  return (
    <div
      className="flex h-dvh items-center justify-center bg-wv-app"
      aria-hidden="true"
    >
      <LoadingMark className="h-10" reveal />
    </div>
  );
}

/**
 * Walks a new install through its first provider and its folders before the
 * Next interface opens.
 *
 * The server decides whether the walk is owed, so it shows once per install
 * rather than once per browser, and an install that already had a provider
 * when it upgraded never sees it. The decision is taken once per page load: a
 * refetch never pulls the interface out from under someone. If the question
 * cannot be answered the interface opens as usual.
 */
export function FirstRunGate({ children }: { children: ReactNode }) {
  const [decision, setDecision] = useState<"pending" | "wizard" | "app">(
    "pending",
  );
  const [{ data, error, fetching }] = useQuery<FirstRunSetupState>({
    query: FIRST_RUN_SETUP_QUERY,
    requestPolicy: "network-only",
  });

  const [, finishSetup] = useMutation(FINISH_FIRST_RUN_SETUP_MUTATION);

  useEffect(() => {
    if (decision !== "pending" || fetching || (!data && !error)) {
      return;
    }
    const owed = !error && data?.firstRunSetup.pending === true;
    // The Android app has its own first screen, so its window records the
    // setup as skipped and goes to the queue.
    if (owed && isDeviceSession()) {
      void finishSetup({});
    }
    setDecision(owed && !isDeviceSession() ? "wizard" : "app");
  }, [data, decision, error, fetching, finishSetup]);

  if (decision === "pending") {
    return <GatePlaceholder />;
  }
  if (decision === "wizard") {
    return (
      <Suspense fallback={<GatePlaceholder />}>
        <FirstRunWizard onDone={() => setDecision("app")} />
      </Suspense>
    );
  }
  return <>{children}</>;
}
