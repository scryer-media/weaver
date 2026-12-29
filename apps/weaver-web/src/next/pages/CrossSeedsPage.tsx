// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { Link, Navigate } from "react-router";
import { useMutation, useQuery } from "urql";
import {
  CROSS_SEED_SNATCHES_QUERY,
  SEARCH_CROSS_SEEDS_NOW_MUTATION,
} from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import {
  crossSeedOriginKey,
  crossSeedSearchNowKey,
  crossSeedSourceKindKey,
  snatchDecisionKey,
  snatchStateKey,
  type CrossSeedSearchNow,
  type CrossSeedSnatchPage,
} from "@/lib/cross-seeds";
import { normalizeGraphqlTimestamp } from "@/lib/job-types";
import { usePageVisible } from "@/lib/page-visible";
import { AlphaTag, EmptyState } from "../components/chrome";
import { SecondaryButton } from "../components/controls";
import { CursorPager } from "../components/CursorPager";
import { GridHeader, GridRow } from "../components/rows";
import { EM_DASH, formatCount, formatDate } from "../data/format";
import {
  useCrossSeedingPresence,
  useCrossSeedSearchOn,
} from "../data/use-cross-seeding";
import { TorrentsOnly } from "../data/use-torrents-shown";
import { NextShell } from "../shell/NextShell";
import { AttentionBlock, UptimeBlock } from "../shell/rail-blocks";
import { NextRouteFallback } from "../shell/route-states";

const COLUMNS = {
  base: "minmax(0,1fr) minmax(0,1.2fr)",
  sm: "180px 110px minmax(0,1fr) 140px 90px",
};
const WIDE_ONLY = "max-sm:hidden";
const PAGE_SIZE = 50;

/** The items cross-seeds were asked for, the newest first, a page at a time. */
export function CrossSeedsPage() {
  return (
    <TorrentsOnly
      fallback={<Navigate to="/" replace />}
      pending={<NextRouteFallback />}
    >
      <WhileOn />
    </TorrentsOnly>
  );
}

/** Waits for the server's answer, so a direct visit does not leave early. */
function WhileOn() {
  const presence = useCrossSeedingPresence();
  switch (presence) {
    case "ON":
      return <CrossSeedActivity />;
    case "OFF":
      return <Navigate to="/" replace />;
    case "UNKNOWN":
      return <NextRouteFallback />;
  }
}

function CrossSeedActivity() {
  const t = useTranslate();
  const visible = usePageVisible();
  const searches = useCrossSeedSearchOn();
  // Where each page reached so far starts; the last is the one shown.
  const [starts, setStarts] = useState<(string | null)[]>([null]);
  // Read as the page opens, as it turns and as the tab is shown again.
  const [{ data, error, fetching }, reread] = useQuery<{
    crossSeedSnatches: CrossSeedSnatchPage;
  }>({
    query: CROSS_SEED_SNATCHES_QUERY,
    variables: { first: PAGE_SIZE, after: starts[starts.length - 1] },
    requestPolicy: "network-only",
    pause: !visible,
  });
  const [{ data: asked, error: unasked, fetching: asking }, searchNow] =
    useMutation<{ searchCrossSeedsNow: CrossSeedSearchNow }>(
      SEARCH_CROSS_SEEDS_NOW_MUTATION,
    );
  const said = asked?.searchCrossSeedsNow;
  const page = data?.crossSeedSnatches;
  const nextCursor = page?.nextCursor ?? null;

  return (
    <NextShell
      title={t("next.nav.crossSeeds")}
      titleTag={<AlphaTag />}
      controls={
        <>
          {searches ? (
            <SecondaryButton
              icon="search"
              disabled={asking}
              onClick={() => void searchNow({ jobId: null })}
            >
              {t("next.crossSeed.searchNow")}
            </SecondaryButton>
          ) : null}
          <SecondaryButton
            disabled={fetching}
            onClick={() => reread({ requestPolicy: "network-only" })}
          >
            {t("action.refresh")}
          </SecondaryButton>
        </>
      }
      railMiddle={<AttentionBlock />}
      railFooter={<UptimeBlock />}
      statusNote={
        said === undefined ? undefined : t(crossSeedSearchNowKey(said))
      }
    >
      <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-y-auto bg-wv-list">
        {[error, unasked].map((failed, index) =>
          failed === undefined ? null : (
            <div
              key={index}
              role="alert"
              className="border-b border-wv-hairline px-4 py-3 text-[13px] text-wv-error-text sm:px-[22px]"
            >
              {failed.graphQLErrors[0]?.message ?? failed.message}
            </div>
          ),
        )}
        {page === undefined ? (
          error === undefined ? (
            <EmptyState loading title={t("next.common.loading")} />
          ) : null
        ) : page.items.length === 0 && starts.length === 1 ? (
          <EmptyState title={t("next.crossSeed.empty")} />
        ) : (
          <div className="flex flex-col" aria-busy={fetching}>
            <GridHeader
              columns={COLUMNS}
              gap={14}
              cells={[
                t("next.schedules.time"),
                t("next.crossSeed.origin"),
                t("next.rss.decisionColumn"),
                t("next.networking.pools.state"),
                t("next.crossSeed.attempts"),
              ]}
              cellClassNames={[
                undefined,
                WIDE_ONLY,
                undefined,
                WIDE_ONLY,
                WIDE_ONLY,
              ]}
            />
            {page.items.map((item, index) => {
              const origin =
                item.origin === null
                  ? EM_DASH
                  : t(crossSeedOriginKey(item.origin));
              const state = t(snatchStateKey(item.state));
              const attempts = formatCount(item.attempts);
              return (
                <GridRow
                  key={`${starts.length}-${index}`}
                  columns={COLUMNS}
                  gap={14}
                  className="min-h-[38px] border-b border-wv-hairline px-4 py-2 text-[12.5px] sm:px-[22px]"
                >
                  <span className="truncate font-wv-mono text-[12px] text-wv-tertiary">
                    {formatDate(normalizeGraphqlTimestamp(item.at))}
                  </span>
                  <span className="hidden truncate text-wv-muted sm:block">
                    {origin}
                  </span>
                  <span className="flex min-w-0 flex-col text-wv-fg">
                    <span className="flex min-w-0 items-baseline gap-2">
                      <span className="truncate">
                        {item.decision === null
                          ? EM_DASH
                          : t(snatchDecisionKey(item.decision))}
                      </span>
                      {item.madeJobId === null ? null : (
                        <Link
                          to={`/jobs/${item.madeJobId}`}
                          aria-label={`${t("next.protocol.torrent")} #${item.madeJobId}`}
                          className="flex-none text-wv-accent hover:underline"
                        >
                          #{item.madeJobId}
                        </Link>
                      )}
                    </span>
                    {item.sourceKind === null ? null : (
                      <span className="flex min-w-0 items-baseline gap-1 text-[11.5px] text-wv-muted">
                        <span className="truncate">
                          {t("next.crossSeed.source")} ·{" "}
                          {t(crossSeedSourceKindKey(item.sourceKind))}
                        </span>
                        {item.sourceJobId === null ? null : (
                          <Link
                            to={`/jobs/${item.sourceJobId}`}
                            aria-label={`${t(crossSeedSourceKindKey(item.sourceKind))} #${item.sourceJobId}`}
                            className="flex-none text-wv-accent hover:underline"
                          >
                            #{item.sourceJobId}
                          </Link>
                        )}
                      </span>
                    )}
                    {item.nextAttemptAt === null ? null : (
                      <span className="truncate text-[11.5px] text-wv-muted">
                        {t("next.crossSeed.nextAttempt", {
                          time: formatDate(
                            normalizeGraphqlTimestamp(item.nextAttemptAt),
                          ),
                        })}
                      </span>
                    )}
                    <span className="truncate text-[11.5px] text-wv-muted sm:hidden">
                      {[origin, state, attempts].join(" · ")}
                    </span>
                  </span>
                  <span className="hidden truncate text-wv-muted sm:block">
                    {state}
                  </span>
                  <span className="hidden truncate font-wv-mono text-[12px] text-wv-muted sm:block">
                    {attempts}
                  </span>
                </GridRow>
              );
            })}
            {starts.length === 1 && nextCursor === null ? null : (
              <div className="flex items-center justify-end gap-3 px-4 py-3 sm:px-[22px]">
                <CursorPager
                  onPrevious={
                    fetching || starts.length === 1
                      ? null
                      : () => setStarts(starts.slice(0, -1))
                  }
                  onNext={
                    fetching || nextCursor === null
                      ? null
                      : () => setStarts([...starts, nextCursor])
                  }
                />
              </div>
            )}
          </div>
        )}
      </div>
    </NextShell>
  );
}
