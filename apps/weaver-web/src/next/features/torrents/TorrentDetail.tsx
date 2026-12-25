// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Link } from "react-router";
import { useClient, useMutation, useQuery, useSubscription } from "urql";
import {
  ADD_TORRENT_PEERS_MUTATION,
  ADD_TORRENT_TRACKERS_MUTATION,
  BAN_TORRENT_PEER_MUTATION,
  CROSS_SEED_SOURCE_QUERY,
  DHT_ANNOUNCE_TORRENT_MUTATION,
  REANNOUNCE_TORRENT_MUTATION,
  REMOVE_TORRENT_TRACKERS_MUTATION,
  RENAME_TORRENT_FILE_MUTATION,
  RENAME_TORRENT_FOLDER_MUTATION,
  REPLACE_TORRENT_TRACKERS_MUTATION,
  SET_TORRENT_FILE_PRIORITIES_MUTATION,
  SET_TORRENT_FIRST_LAST_PIECE_FIRST_MUTATION,
  SET_TORRENT_RATE_LIMITS_MUTATION,
  SET_TORRENT_SEEDING_MUTATION,
  SET_TORRENT_SEQUENTIAL_MUTATION,
  TORRENT_CROSS_SEEDS_QUERY,
  TORRENT_FILE_UPDATES_SUBSCRIPTION,
  TORRENT_PEERS_QUERY,
  TORRENT_UNPACKED_FILES_QUERY,
  TORRENT_UPDATES_SUBSCRIPTION,
} from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  crossSeedSourceKindKey,
  crossSeedStateKey,
  type CrossSeedPage,
  type CrossSeedRow,
} from "@/lib/cross-seeds";
import { usePageVisible } from "@/lib/page-visible";
import {
  fileFolders,
  torrentErrorText,
  resolvedByKey,
  trackerMessage,
  trackerSourceKey,
  type SettingLevel,
  type TorrentActionError,
  type TorrentData,
  type TorrentFileData,
  type TorrentFilePageData,
  type TorrentFilePriority,
  type TorrentPeerData,
  type TorrentTrackerData,
  type TorrentUnpackedFileData,
  type TorrentUnpackResult,
} from "@/lib/torrents";
import { announceHosts } from "@/lib/tracker-hosts";
import { DetailBlock, Eyebrow, Field } from "@/next/components/chrome";
import { BulkCluster, BulkMenu } from "@/next/components/BulkBar";
import {
  CheckBox,
  SecondaryButton,
  Select,
  Toggle,
} from "@/next/components/controls";
import { CursorPager } from "@/next/components/CursorPager";
import { RecordEditor } from "@/next/components/RecordEditor";
import { GridRow, RowIconButton } from "@/next/components/rows";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import { RecordCard } from "@/next/components/cards";
import { cn } from "@/lib/utils";
import {
  EM_DASH,
  formatCount,
  formatRate,
  formatSize,
} from "@/next/data/format";
import { useNextData } from "@/next/data/next-data";
import { LimitControl } from "@/next/features/networking/limits";
import { NoticeBand } from "@/next/features/networking/presentation";
import {
  informationFields,
  trackerInterval,
  transferFields,
  transferNote,
  type TorrentField,
} from "@/next/features/torrents/general";
import {
  PEER_PAGE_SIZE,
  nextPeerSort,
  peerConnectionLabel,
  peerPage,
  peerPageCount,
  peerSortFor,
  peersOfPage,
  sortPeers,
  type PeerSort,
  type PeerSortKey,
} from "@/next/features/torrents/peers";
import {
  rateLimitEdits,
  type RateLimits,
} from "@/next/features/torrents/rate-limits";
import { rereadOnChange } from "@/next/features/torrents/reread";
import { useTorrentRouteName } from "@/next/features/torrents/route-name";
import { countLabel } from "@/next/i18n/labels";
import { testIds, torrentIds } from "@/next/testids";
import {
  durationText,
  seedingFields,
  seedingFrom,
  seedingInherits,
  seedingInput,
  type SeedingPolicy,
} from "@/next/pages/settings/seeding";

const TRACKER_COLUMNS = {
  // The actions column is max-content in every row; the heading row carries
  // an invisible copy of the actions so it is as wide there.
  base: "minmax(0,1fr) 88px max-content",
  sm: "minmax(0,1.2fr) 150px 88px 56px 64px 56px minmax(0,1fr) max-content",
};
const FILE_COLUMNS = {
  // Below sm the box column is a finger wide, and the progress and rename
  // sit under the name, which wraps.
  base: "44px minmax(0,1fr) 120px",
  sm: "14px minmax(0,1fr) 90px 72px 120px",
};
const LIMIT_COLUMNS = { base: "minmax(0,1fr) max-content" };
const NO_PEERS: TorrentPeerData[] = [];
/** The files the detail shows at once; the rest are a page away. */
const FILE_PAGE_SIZE = 200;
/** The unpacked files read at once; the rest come on asking. */
const UNPACKED_PAGE_SIZE = 100;
const PEER_COLUMNS = {
  // Each row is its own grid, so every column but the shared 1fr ones has a
  // fixed width: a max-content one sized by the Ban button would sit wider in
  // the rows than in the headings and move every column after it.
  base: "minmax(0,1fr) 72px 44px",
  sm: "minmax(0,1fr) minmax(0,1fr) 84px 72px 90px 90px 44px",
};

/**
 * A torrent job's torrent, followed while the page shows it and the tab is
 * visible: sent at once and again each time it moves, a change made from
 * this screen included. Shown again, the tab reads it afresh.
 */
export function useTorrent(id: number, active: boolean) {
  const { connection } = useNextData("connection");
  const visible = usePageVisible();
  // Each push is the whole torrent as it now is, and null once it is gone.
  const [{ data }] = useSubscription<
    { torrentUpdates: TorrentData | null },
    TorrentData | null
  >(
    {
      query: TORRENT_UPDATES_SUBSCRIPTION,
      variables: { id },
      pause: !active || !visible || connection.isDisconnected,
    },
    (_held, pushed) => pushed.torrentUpdates,
  );
  return { torrent: active ? (data ?? null) : null };
}

const ACTION_KEYS = {
  STOP: "next.seeding.actionStop",
  REMOVE: "next.seeding.actionRemove",
  REMOVE_WITH_DATA: "next.seeding.actionRemoveWithData",
  SUPER_SEED: "next.seeding.actionSuperSeed",
} as const;

/** A torrent's seeding terms in force, each with the level it comes from. */
function seedingRows(
  t: Translate,
  torrent: TorrentData,
): { term: string; label: string; value: string; level: SettingLevel }[] {
  const terms = torrent.seedingPolicy;
  const minutes = (value: number | null) =>
    value === null ? t("next.seeding.noGoal") : durationText(t, value);
  return [
    {
      term: "ratioGoal",
      label: t("next.seeding.ratioGoal"),
      value:
        terms.ratioGoal === null
          ? t("next.seeding.noGoal")
          : terms.ratioGoal.toFixed(2),
      level: terms.levels.ratioGoal,
    },
    {
      term: "seedTimeGoalMinutes",
      label: t("next.seeding.seedTimeGoal"),
      value: minutes(terms.seedTimeGoalMinutes),
      level: terms.levels.seedTimeGoalMinutes,
    },
    {
      term: "inactiveGoalMinutes",
      label: t("next.seeding.inactiveGoal"),
      value: minutes(terms.inactiveGoalMinutes),
      level: terms.levels.inactiveGoalMinutes,
    },
    {
      term: "mode",
      label: t("next.seeding.mode"),
      value: t(
        terms.mode === "ALL" ? "next.seeding.modeAll" : "next.seeding.modeAny",
      ),
      level: terms.levels.mode,
    },
    {
      term: "action",
      label: t("next.seeding.action"),
      value: t(ACTION_KEYS[terms.action]),
      level: terms.levels.action,
    },
    {
      term: "seedTimeCounting",
      label: t("next.seeding.seedTimeCounting"),
      value: t(
        terms.seedTimeCounting === "CONSECUTIVE"
          ? "next.seeding.countingConsecutive"
          : "next.seeding.countingCumulative",
      ),
      level: terms.levels.seedTimeCounting,
    },
    {
      term: "uploadCap",
      label: t("next.seeding.uploadCap"),
      value: terms.uploadCap === null ? EM_DASH : formatRate(terms.uploadCap),
      level: terms.levels.uploadCap,
    },
  ];
}

/** Where a term in force comes from: the torrent itself, its tracker rule, its category, or the global settings. */
function levelText(
  t: Translate,
  torrent: TorrentData,
  level: SettingLevel,
): string {
  switch (level) {
    case "TORRENT":
      return t("next.torrent.seedingFromTorrent");
    case "TRACKER_RULE":
      return t("next.torrent.seedingFromTrackerRule", {
        name: torrent.trackerRuleName ?? "",
      });
    case "CATEGORY":
      return t("next.torrent.seedingFromCategory", {
        name: torrent.category ?? "",
      });
    case "GLOBAL":
      return t("next.torrent.seedingFromGlobal");
  }
}

/** A general section's rows in qBittorrent's three columns; a wide row spans them. */
function GeneralGrid({
  fields,
  children,
}: {
  fields: TorrentField[];
  /** Cells after the fields. */
  children?: ReactNode;
}) {
  return (
    <div className="grid grid-cols-2 gap-x-4 gap-y-[13px] sm:grid-cols-3">
      {fields.map((field) => (
        <div
          key={field.key}
          data-testid={torrentIds.field(field.key)}
          className={field.wide ? "col-span-full min-w-0" : "min-w-0"}
        >
          <Field label={field.label} value={field.value} title={field.value} />
        </div>
      ))}
      {children}
    </div>
  );
}

/** The torrent a cross-seed was made from, by its name, or its number until that is read. */
function CrossSeedSource({ id }: { id: number }) {
  const t = useTranslate();
  const [{ data }] = useQuery<{
    torrent: { id: number; name: string } | null;
  }>({ query: CROSS_SEED_SOURCE_QUERY, variables: { id } });
  const name = data?.torrent?.id === id ? data.torrent.name : `#${id}`;
  return (
    <div
      data-testid={torrentIds.field("crossSeedOf")}
      className="col-span-full min-w-0"
    >
      <Field
        label={t("next.crossSeed.source")}
        title={name}
        value={
          <Link to={`/jobs/${id}`} className="text-wv-accent hover:underline">
            {name}
          </Link>
        }
      />
    </div>
  );
}

/** The finished Usenet job a cross-seed was made from. */
function CrossSeedUsenetJob({ id }: { id: number }) {
  const t = useTranslate();
  const name = `${t(crossSeedSourceKindKey("USENET"))} #${id}`;
  return (
    <div
      data-testid={torrentIds.field("crossSeedUsenetJobId")}
      className="col-span-full min-w-0"
    >
      <Field
        label={t("next.crossSeed.source")}
        title={name}
        value={
          <Link to={`/jobs/${id}`} className="text-wv-accent hover:underline">
            {name}
          </Link>
        }
      />
    </div>
  );
}

const CROSS_SEED_COLUMNS = {
  base: "minmax(0,1fr) max-content",
  sm: "minmax(0,1.6fr) minmax(0,1fr) 150px",
};
const CROSS_SEED_PAGE_SIZE = 25;
const NO_CROSS_SEEDS: CrossSeedRow[] = [];

/**
 * The torrents made from this one's files, a page at a time and none drawn
 * when there are none. Read as it opens, as a page turns and as the tab is
 * shown again.
 */
function CrossSeedsBlock({ id }: { id: number }) {
  const t = useTranslate();
  const visible = usePageVisible();
  // Where each page reached so far starts; the last is the one shown.
  const [starts, setStarts] = useState<(string | null)[]>([null]);
  const [{ data, fetching }] = useQuery<{
    torrent: { id: number; crossSeeds: CrossSeedPage } | null;
  }>({
    query: TORRENT_CROSS_SEEDS_QUERY,
    variables: {
      id,
      first: CROSS_SEED_PAGE_SIZE,
      after: starts[starts.length - 1],
    },
    requestPolicy: "network-only",
    pause: !visible,
  });
  const page = data?.torrent?.crossSeeds;
  const rows = page?.items ?? NO_CROSS_SEEDS;
  if (page === undefined || (page.totalCount === 0 && starts.length === 1)) {
    return null;
  }
  const before = (starts.length - 1) * CROSS_SEED_PAGE_SIZE;
  const { nextCursor } = page;
  return (
    <DetailBlock
      id="cross-seeds"
      title={t("next.nav.crossSeeds")}
      note={countLabel(t, "next.crossSeed.count", page.totalCount)}
    >
      <GridRow columns={CROSS_SEED_COLUMNS} gap={14} className="h-[28px]">
        <Eyebrow tone="rail" className="truncate">
          {t("next.files.name")}
        </Eyebrow>
        <Eyebrow tone="rail" className="truncate max-sm:hidden">
          {t("next.torrentDash.tracker")}
        </Eyebrow>
        <Eyebrow tone="rail" className="truncate">
          {t("next.networking.pools.state")}
        </Eyebrow>
      </GridRow>
      <div className="flex min-w-0 flex-col">
        {rows.map((row) => {
          const hosts = announceHosts(
            row.trackers.map((tracker) => tracker.url),
          ).join(", ");
          return (
            <GridRow
              key={row.id}
              columns={CROSS_SEED_COLUMNS}
              gap={14}
              className="h-[38px] border-t border-wv-hairline"
            >
              <Link
                to={`/jobs/${row.id}`}
                title={row.name}
                className="min-w-0 truncate text-[12.5px] text-wv-accent hover:underline"
              >
                {row.name}
              </Link>
              <span
                title={hosts}
                className="hidden min-w-0 truncate font-wv-mono text-[12px] text-wv-tertiary sm:block"
              >
                {hosts === "" ? EM_DASH : hosts}
              </span>
              <span className="truncate text-[12px] text-wv-muted">
                {t(crossSeedStateKey(row.state))}
              </span>
            </GridRow>
          );
        })}
      </div>
      {starts.length > 1 || nextCursor !== null ? (
        <div className="flex items-center justify-end gap-3 border-t border-wv-hairline pt-3">
          <CursorPager
            range={
              rows.length === 0
                ? undefined
                : t("next.pagination.range", {
                    from: formatCount(before + 1),
                    to: formatCount(before + rows.length),
                    total: formatCount(page.totalCount),
                  })
            }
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
      ) : null}
    </DetailBlock>
  );
}

/** A torrent's peer connections, read as they are first shown and again each time the torrent pushes an update. */
export function useTorrentPeers(torrent: TorrentData) {
  const [{ data }, reread] = useQuery<{
    torrent: { id: number; peerConnections: TorrentPeerData[] } | null;
  }>({
    query: TORRENT_PEERS_QUERY,
    variables: { id: torrent.id },
    requestPolicy: "network-only",
  });
  // The query reads the peers at mount; each later push of the torrent
  // reads them again, once.
  const readFor = useRef(torrent);
  useEffect(() => {
    if (readFor.current === torrent) {
      return;
    }
    readFor.current = torrent;
    reread({ requestPolicy: "network-only" });
  }, [torrent, reread]);
  return { peers: data?.torrent?.peerConnections ?? NO_PEERS, reread };
}

/**
 * A torrent's peer connections, read again each time the torrent pushes an
 * update, each with its ban. They are read whole and shown a page of 25 at a
 * time: by download speed while the torrent downloads and by upload speed
 * while it uploads, until a heading is clicked, then by that column.
 */
function PeersBlock({
  torrent,
  onReport,
}: {
  torrent: TorrentData;
  onReport: (message: string) => void;
}) {
  const t = useTranslate();
  const { peers, reread } = useTorrentPeers(torrent);
  const [banState, banPeer] = useMutation(BAN_TORRENT_PEER_MUTATION);
  const [addState, addPeers] = useMutation(ADD_TORRENT_PEERS_MUTATION);
  const touch = useTouchLayout();
  // The addresses being typed while the add is open, else null.
  const [adding, setAdding] = useState<string | null>(null);
  const [addError, setAddError] = useState<string | null>(null);
  // Null until a heading is clicked: the order then follows the torrent, so
  // a download that finishes turns to its uploads by itself.
  const [chosen, setChosen] = useState<PeerSort | null>(null);
  const sort = chosen ?? peerSortFor(torrent);
  const [asked, setAsked] = useState(0);
  const sorted = useMemo(() => sortPeers(peers, sort), [peers, sort]);
  // Peers leaving can empty the page asked for: the last one there is shows.
  const page = peerPage(asked, sorted.length);
  const pageCount = peerPageCount(sorted.length);
  const shown = peersOfPage(sorted, page);
  const sortBy = (key: PeerSortKey) => {
    setChosen(nextPeerSort(sort, key));
    setAsked(0);
  };
  const heading = (key: PeerSortKey, label: string, className?: string) => (
    <PeerHeading
      sortKey={key}
      label={label}
      sort={sort}
      onSort={sortBy}
      className={className}
    />
  );

  const ban = (address: string) => {
    void banPeer({ id: torrent.id, address }).then((result) => {
      if (result.error) {
        onReport(torrentErrorText(result.error));
        return;
      }
      reread({ requestPolicy: "network-only" });
    });
  };

  const add = () => {
    if (adding === null) return;
    const named = adding
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => line !== "");
    void addPeers({ id: torrent.id, peers: named }).then((result) => {
      if (result.error) {
        setAddError(torrentErrorText(result.error));
        return;
      }
      setAdding(null);
      reread({ requestPolicy: "network-only" });
    });
  };

  // A private torrent takes peers from its trackers alone.
  const actions = torrent.private ? null : (
    <SmallAction
      tone="accent"
      onClick={() => {
        setAddError(null);
        setAdding("");
      }}
    >
      {t("next.torrent.addPeers")}
    </SmallAction>
  );

  return (
    <DetailBlock
      id="peers"
      title={t("next.torrent.peers")}
      note={countLabel(t, "next.torrent.peerCount", peers.length)}
      right={touch ? undefined : actions}
    >
      {touch ? actions : null}
      <RecordEditor
        open={adding !== null}
        title={t("next.torrent.addPeers")}
        note={torrent.name}
        error={addError}
        busy={addState.fetching}
        onSave={add}
        onDismiss={() => setAdding(null)}
        sections={
          adding === null
            ? []
            : [
                {
                  id: "peers",
                  title: t("next.torrent.peers"),
                  fields: [
                    {
                      id: "peer-addresses",
                      label: t("next.torrent.peerAddresses"),
                      control: {
                        kind: "textarea",
                        rows: 6,
                        value: adding,
                        onChange: (value: string) => setAdding(value),
                      },
                    },
                  ],
                },
              ]
        }
      />
      {peers.length === 0 ? (
        <span className="text-[12.5px] text-wv-muted">{EM_DASH}</span>
      ) : (
        <>
          <GridRow
            columns={PEER_COLUMNS}
            gap={14}
            className="h-[28px]"
            testId={torrentIds.peerHeadings}
          >
            {heading("address", t("next.dns.address"))}
            {heading("client", t("next.torrent.peerClient"), "hidden sm:flex")}
            {heading(
              "connection",
              t("next.torrent.peerConnection"),
              "hidden justify-center sm:flex",
            )}
            {heading(
              "progress",
              t("next.networking.speed.progress"),
              "justify-center",
            )}
            {heading(
              "downloadBps",
              t("next.quota.download"),
              "hidden justify-center sm:flex",
            )}
            {heading(
              "uploadBps",
              t("next.quota.upload"),
              "hidden justify-center sm:flex",
            )}
            <span />
          </GridRow>
          {/*
            The rows reorder as the peers' speeds move. Left as candidates,
            one of them becomes the browser's scroll anchor and the page
            scrolls after it each time it moves, so none of them is one.
          */}
          <div className="flex min-w-0 flex-col [overflow-anchor:none]">
            {shown.map((peer) => (
              <GridRow
                key={peer.address}
                columns={PEER_COLUMNS}
                gap={14}
                className="h-[38px] border-t border-wv-hairline"
                title={peer.address}
              >
                <span className="min-w-0 truncate font-wv-mono text-[12px] text-wv-fg">
                  {peer.address}
                </span>
                <span
                  className="hidden min-w-0 truncate text-[12px] text-wv-tertiary sm:block"
                  title={peer.client}
                >
                  {peer.client}
                </span>
                <span className="hidden text-center font-wv-mono text-[12px] text-wv-muted sm:block">
                  {peerConnectionLabel(peer.connection)}
                </span>
                <span className="text-center font-wv-mono text-[12px] text-wv-muted">{`${(peer.progress * 100).toFixed(1)}%`}</span>
                <span className="hidden text-center font-wv-mono text-[12px] text-wv-muted sm:block">
                  {`↓ ${formatRate(peer.downloadBps)}`}
                </span>
                <span className="hidden text-center font-wv-mono text-[12px] text-wv-muted sm:block">
                  {`↑ ${formatRate(peer.uploadBps)}`}
                </span>
                {/* A ban is of an IP address, and a peer on I2P has none. */}
                {peer.connection === "I2P" ? (
                  <span />
                ) : (
                  <SmallAction
                    tone="danger"
                    disabled={banState.fetching}
                    onClick={() => ban(peer.address)}
                  >
                    {t("next.torrent.ban")}
                  </SmallAction>
                )}
              </GridRow>
            ))}
          </div>
          {pageCount > 1 ? (
            <div className="flex items-center justify-end gap-3 border-t border-wv-hairline pt-3">
              <span
                data-testid={torrentIds.peerRange}
                className="font-wv-mono text-[11.5px] whitespace-nowrap text-wv-muted"
              >
                {t("next.pagination.range", {
                  from: formatCount(page * PEER_PAGE_SIZE + 1),
                  to: formatCount(page * PEER_PAGE_SIZE + shown.length),
                  total: formatCount(sorted.length),
                })}
              </span>
              <SecondaryButton
                size="compact"
                testId={torrentIds.peerPrevious}
                disabled={page === 0}
                onClick={() => setAsked(page - 1)}
              >
                {t("action.previous")}
              </SecondaryButton>
              <SecondaryButton
                size="compact"
                testId={torrentIds.peerNext}
                disabled={page + 1 >= pageCount}
                onClick={() => setAsked(page + 1)}
              >
                {t("action.next")}
              </SecondaryButton>
            </div>
          ) : null}
        </>
      )}
    </DetailBlock>
  );
}

/** A heading of the peers: a click sorts by its column, a second turns the order round. */
function PeerHeading({
  sortKey,
  label,
  sort,
  onSort,
  className,
}: {
  sortKey: PeerSortKey;
  label: string;
  sort: PeerSort;
  onSort: (key: PeerSortKey) => void;
  className?: string;
}) {
  const active = sort.key === sortKey;
  return (
    <button
      type="button"
      data-testid={torrentIds.peerSort(sortKey)}
      aria-sort={
        active ? (sort.descending ? "descending" : "ascending") : undefined
      }
      onClick={() => onSort(sortKey)}
      className={cn(
        "flex min-w-0 cursor-pointer items-center font-wv-mono text-[11px] whitespace-nowrap hover:text-wv-fg",
        active ? "text-wv-fg" : "text-wv-muted",
        className,
      )}
    >
      {/* The arrow hangs past the label, so a centered label sits over its column's figures. */}
      <span className="relative min-w-0">
        <span className="block truncate">{label}</span>
        {active ? (
          <span aria-hidden className="absolute top-0 left-full pl-1">
            {sort.descending ? "↓" : "↑"}
          </span>
        ) : null}
      </span>
    </button>
  );
}

/**
 * The torrent's own download and upload limits, each set as it changes; off
 * is unlimited.
 */
function LimitsBlock({
  torrent,
  onReport,
}: {
  torrent: TorrentData;
  onReport: (message: string) => void;
}) {
  const t = useTranslate();
  const [, setLimits] = useMutation<{
    setTorrentRateLimits: {
      id: number;
      uploadLimitBps: number | null;
      downloadLimitBps: number | null;
    };
  }>(SET_TORRENT_RATE_LIMITS_MUTATION);
  const [edits] = useState(() =>
    rateLimitEdits({
      uploadBps: torrent.uploadLimitBps,
      downloadBps: torrent.downloadLimitBps,
    }),
  );
  useEffect(() => {
    edits.pushed({
      uploadBps: torrent.uploadLimitBps,
      downloadBps: torrent.downloadLimitBps,
    });
  }, [edits, torrent.uploadLimitBps, torrent.downloadLimitBps]);
  const send = (change: Partial<RateLimits>) =>
    edits.edit(change, async (limits) => {
      const result = await setLimits({ id: torrent.id, ...limits });
      if (result.error) onReport(torrentErrorText(result.error));
      const answer = result.error ? null : result.data?.setTorrentRateLimits;
      return answer
        ? {
            uploadBps: answer.uploadLimitBps,
            downloadBps: answer.downloadLimitBps,
          }
        : null;
    });
  const rows = [
    {
      label: t("next.torrent.downloadLimit"),
      value: torrent.downloadLimitBps,
      set: (downloadBps: number | null) => send({ downloadBps }),
    },
    {
      label: t("next.torrent.uploadLimit"),
      value: torrent.uploadLimitBps,
      set: (uploadBps: number | null) => send({ uploadBps }),
    },
  ];
  return (
    <DetailBlock id="limits" title={t("next.torrent.limits")}>
      {rows.map((row) => (
        <GridRow
          key={row.label}
          columns={LIMIT_COLUMNS}
          gap={14}
          className="min-h-[46px] border-t border-wv-hairline"
        >
          <span className="min-w-0 truncate text-[12.5px] text-wv-fg">
            {row.label}
          </span>
          <LimitControl
            label={row.label}
            value={row.value}
            onChange={row.set}
          />
        </GridRow>
      ))}
    </DetailBlock>
  );
}

/** The tracker being added to or edited, as its dialog holds it. */
type TrackerEdit =
  | { kind: "add"; urls: string }
  | { kind: "edit"; from: TorrentTrackerData; url: string };

const count = (value: number | null) =>
  value === null ? EM_DASH : String(value);

/**
 * A torrent's trackers, each with how announcing to it went, and the
 * actions on them: add, edit, remove and reannounce.
 */
/** The tone of a small row action: plain, one that adds or changes, or one that removes. */
type ActionTone = "plain" | "accent" | "danger";

const ACTION_TONE: Record<ActionTone, string> = {
  plain: "",
  accent: "!border-wv-accent/50 text-wv-accent hover:!border-wv-accent",
  danger:
    "!border-wv-danger-border bg-wv-danger-bg text-wv-error-text hover:!border-wv-danger-border-hover hover:bg-wv-danger-bg-hover",
};

/** A small bordered action that fits a table row or a section heading. */
function SmallAction({
  tone = "plain",
  disabled,
  onClick,
  testId,
  children,
}: {
  tone?: ActionTone;
  disabled?: boolean;
  onClick: () => void;
  testId?: string;
  children: ReactNode;
}) {
  return (
    <SecondaryButton
      size="compact"
      testId={testId}
      disabled={disabled}
      onClick={onClick}
      className={cn(
        "h-6 px-2 text-[11.5px]",
        disabled ? "" : ACTION_TONE[tone],
      )}
    >
      {children}
    </SecondaryButton>
  );
}

/** Who named the tracker, and who resolves its name; whole on hover when the column cuts it. */
function TrackerSource({
  tracker,
}: {
  tracker: TorrentData["trackers"][number];
}) {
  const t = useTranslate();
  const source = [
    t(trackerSourceKey(tracker.source)),
    tracker.resolvedBy && t(resolvedByKey(tracker.resolvedBy)),
  ]
    .filter(Boolean)
    .join(" · ");
  return (
    <span
      className="hidden min-w-0 truncate font-wv-mono text-[11.5px] text-wv-muted sm:block"
      title={source}
    >
      {source}
    </span>
  );
}

function TrackersBlock({
  torrent,
  onReport,
}: {
  torrent: TorrentData;
  onReport: (message: string) => void;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [addState, addTrackers] = useMutation(ADD_TORRENT_TRACKERS_MUTATION);
  const [replaceState, replaceTrackers] = useMutation(
    REPLACE_TORRENT_TRACKERS_MUTATION,
  );
  const [removeState, removeTrackers] = useMutation(
    REMOVE_TORRENT_TRACKERS_MUTATION,
  );
  const [reannounceState, reannounce] = useMutation(
    REANNOUNCE_TORRENT_MUTATION,
  );
  const [dhtState, dhtAnnounce] = useMutation(DHT_ANNOUNCE_TORRENT_MUTATION);
  const [editing, setEditing] = useState<TrackerEdit | null>(null);
  const [error, setError] = useState<string | null>(null);
  const busy =
    addState.fetching ||
    replaceState.fetching ||
    removeState.fetching ||
    reannounceState.fetching ||
    dhtState.fetching;

  // The torrent pushes the change; nothing is read again here.
  const settle = (
    result: { error?: TorrentActionError },
    report: (message: string) => void,
  ) => {
    if (result.error) {
      report(torrentErrorText(result.error));
      return false;
    }
    return true;
  };

  const open = (edit: TrackerEdit) => {
    setError(null);
    setEditing(edit);
  };

  const save = () => {
    if (editing === null) return;
    const done = (result: { error?: TorrentActionError }) => {
      if (settle(result, setError)) setEditing(null);
    };
    if (editing.kind === "add") {
      const urls = editing.urls
        .split("\n")
        .map((line) => line.trim())
        .filter((line) => line !== "");
      void addTrackers({ id: torrent.id, urls }).then(done);
      return;
    }
    const { from, url } = editing;
    const trackers = torrent.trackers.map((tracker) => ({
      tier: tracker.tier,
      url: tracker.url === from.url ? url.trim() : tracker.url,
    }));
    void replaceTrackers({ id: torrent.id, trackers }).then(done);
  };

  const remove = (url: string) => {
    void removeTrackers({ id: torrent.id, urls: [url] }).then((result) =>
      settle(result, onReport),
    );
  };

  const announce = (tracker: string | null) => {
    void reannounce({ id: torrent.id, tracker }).then((result) =>
      settle(result, onReport),
    );
  };

  const interval = (tracker: TorrentData["trackers"][number]) => {
    const duration = trackerInterval(tracker);
    if (!duration) return null;
    const label = t("next.torrent.trackerInterval");
    return (
      <span
        title={`${label} · ${duration}`}
        className="block truncate text-[11px] text-wv-muted"
      >
        <span className="sm:sr-only">{label} </span>
        {duration}
      </span>
    );
  };

  // One set for each row; the heading row holds an invisible copy so the
  // max-content column is as wide there as in the rows.
  const rowActions = (tracker: TorrentData["trackers"][number]) => (
    <>
      <SmallAction disabled={busy} onClick={() => announce(tracker.url)}>
        {t("next.torrent.reannounce")}
      </SmallAction>
      <SmallAction
        tone="accent"
        onClick={() => open({ kind: "edit", from: tracker, url: tracker.url })}
      >
        {t("next.common.edit")}
      </SmallAction>
      <SmallAction
        tone="danger"
        disabled={busy}
        onClick={() => remove(tracker.url)}
      >
        {t("next.common.remove")}
      </SmallAction>
    </>
  );

  const actions = (
    <span className="flex gap-2 wv-touch:flex-wrap">
      <SmallAction disabled={busy} onClick={() => announce(null)}>
        {t("next.torrent.reannounce")}
      </SmallAction>
      {/* A private torrent is never looked up on the DHT. */}
      {torrent.private ? null : (
        <SmallAction
          disabled={busy}
          onClick={() =>
            void dhtAnnounce({ id: torrent.id }).then((result) =>
              settle(result, onReport),
            )
          }
        >
          {t("next.torrent.dhtAnnounce")}
        </SmallAction>
      )}
      <SmallAction
        tone="accent"
        onClick={() => open({ kind: "add", urls: "" })}
      >
        {t("next.torrent.addTrackers")}
      </SmallAction>
    </span>
  );

  return (
    <DetailBlock
      id="trackers"
      title={t("next.torrent.trackers")}
      note={countLabel(t, "next.torrent.trackerCount", torrent.trackers.length)}
      right={touch ? undefined : actions}
    >
      {touch ? actions : null}
      {torrent.trackers.length === 0 ? (
        <span className="text-[12.5px] text-wv-muted">{EM_DASH}</span>
      ) : touch ? (
        <div className="-mx-4 flex flex-col [&>*:last-child]:border-b-0">
          {torrent.trackers.map((tracker) => (
            <RecordCard
              key={`${tracker.tier}-${tracker.url}`}
              opens={false}
              rowProps={{
                "data-testid": torrentIds.tracker(tracker.url),
                title: tracker.url,
              }}
              model={{
                name: tracker.url,
                title: (
                  <span className="[overflow-wrap:anywhere] whitespace-normal text-[13px]">
                    {tracker.url}
                  </span>
                ),
                status: (
                  <span
                    data-testid={torrentIds.trackerStatus(
                      tracker.updating ? "UPDATING" : tracker.status,
                    )}
                  >
                    {t(
                      tracker.updating
                        ? "next.torrent.tracker.UPDATING"
                        : `next.torrent.tracker.${tracker.status}`,
                    )}
                    {interval(tracker)}
                  </span>
                ),
                lines: [
                  <span key="counts">
                    {t("next.torrent.seeds")} {count(tracker.seeders)} ·{" "}
                    {t("next.torrent.trackerLeeches")} {count(tracker.leechers)}{" "}
                    · {t("next.torrent.peers")} {count(tracker.announcedPeers)}
                  </span>,
                  ...(trackerMessage(t, tracker)
                    ? [
                        <span key="message" className="text-wv-tertiary">
                          {trackerMessage(t, tracker)}
                        </span>,
                      ]
                    : []),
                ],
                actions: (
                  <span className="flex flex-col gap-2 [&>*]:w-full">
                    {rowActions(tracker)}
                  </span>
                ),
              }}
            />
          ))}
        </div>
      ) : (
        <>
          <GridRow
            columns={TRACKER_COLUMNS}
            gap={14}
            className="h-[28px] font-wv-mono text-[11px] text-wv-muted"
          >
            <span className="min-w-0 truncate">
              {t("next.torrent.trackerUrl")}
            </span>
            <span className="hidden min-w-0 truncate sm:block">
              {t("next.torrent.trackerSource")}
            </span>
            <span className="min-w-0 truncate">
              {t("next.torrent.trackerStatus")}
            </span>
            <span className="hidden min-w-0 truncate text-center sm:block">
              {t("next.torrent.seeds")}
            </span>
            <span className="hidden min-w-0 truncate text-center sm:block">
              {t("next.torrent.trackerLeeches")}
            </span>
            <span className="hidden min-w-0 truncate text-center sm:block">
              {t("next.torrent.peers")}
            </span>
            <span className="hidden min-w-0 truncate sm:block">
              {t("next.torrent.trackerMessage")}
            </span>
            <span aria-hidden className="invisible flex gap-2">
              {rowActions(torrent.trackers[0])}
            </span>
          </GridRow>
          {torrent.trackers.map((tracker) => (
            <GridRow
              key={`${tracker.tier}-${tracker.url}`}
              testId={torrentIds.tracker(tracker.url)}
              columns={TRACKER_COLUMNS}
              gap={14}
              className="h-[38px] border-t border-wv-hairline"
              title={tracker.url}
            >
              <span className="min-w-0 truncate font-wv-mono text-[12px] text-wv-fg">
                {tracker.url}
              </span>
              <TrackerSource tracker={tracker} />
              <span
                data-testid={torrentIds.trackerStatus(
                  tracker.updating ? "UPDATING" : tracker.status,
                )}
                className="font-wv-mono text-[11.5px] text-wv-muted"
              >
                {t(
                  tracker.updating
                    ? "next.torrent.tracker.UPDATING"
                    : `next.torrent.tracker.${tracker.status}`,
                )}
                {interval(tracker)}
              </span>
              <span className="hidden text-center font-wv-mono text-[12px] text-wv-muted sm:block">
                {count(tracker.seeders)}
              </span>
              <span className="hidden text-center font-wv-mono text-[12px] text-wv-muted sm:block">
                {count(tracker.leechers)}
              </span>
              <span className="hidden text-center font-wv-mono text-[12px] text-wv-muted sm:block">
                {count(tracker.announcedPeers)}
              </span>
              <span
                className="hidden min-w-0 truncate text-[12px] text-wv-tertiary sm:block"
                title={trackerMessage(t, tracker) ?? undefined}
              >
                {trackerMessage(t, tracker) ?? ""}
              </span>
              <span className="flex justify-end gap-2">
                {rowActions(tracker)}
              </span>
            </GridRow>
          ))}
        </>
      )}
      <RecordEditor
        open={editing !== null}
        title={t(
          editing?.kind === "edit"
            ? "next.torrent.editTracker"
            : "next.torrent.addTrackers",
        )}
        note={torrent.name}
        error={error}
        busy={busy}
        onSave={save}
        onDismiss={() => setEditing(null)}
        sections={
          editing === null
            ? []
            : [
                {
                  id: "trackers",
                  title: t("next.torrent.trackers"),
                  // A private torrent's trackers are the only place it is
                  // announced: one added by mistake tells an outside tracker
                  // its info hash and this address.
                  body: torrent.private ? (
                    <NoticeBand tone="warn" role="status">
                      {t("next.torrent.privateTrackerWarning")}
                    </NoticeBand>
                  ) : undefined,
                  fields: [
                    editing.kind === "add"
                      ? {
                          id: "tracker-urls",
                          label: t("next.torrent.trackerUrls"),
                          control: {
                            kind: "textarea",
                            rows: 6,
                            value: editing.urls,
                            onChange: (urls: string) =>
                              setEditing({ ...editing, urls }),
                          },
                        }
                      : {
                          id: "tracker-url",
                          label: t("next.torrent.trackerUrl"),
                          control: {
                            kind: "text",
                            type: "url",
                            mono: true,
                            value: editing.url,
                            onChange: (url: string) =>
                              setEditing({ ...editing, url }),
                          },
                        },
                  ],
                },
              ]
        }
      />
    </DetailBlock>
  );
}

/** A file's four levels, by the daemon's own names. */
const PRIORITY_KEYS: Record<TorrentFilePriority, string> = {
  IGNORED: "next.torrent.priority.IGNORED",
  NORMAL: "next.torrent.priority.NORMAL",
  HIGH: "next.torrent.priority.HIGH",
  MAXIMUM: "next.torrent.priority.MAXIMUM",
};

const isPriority = (value: string): value is TorrentFilePriority =>
  Object.hasOwn(PRIORITY_KEYS, value);

/**
 * One page of a torrent's files, followed while the page shows it and the tab
 * is visible: sent at once and again each time its files move. Shown again,
 * the tab reads the page afresh.
 */
export function useTorrentFilePage(
  id: number,
  after: string | null,
): { page: TorrentFilePageData; current: boolean } | null {
  const { connection } = useNextData("connection");
  const visible = usePageVisible();
  const variables = useMemo(
    () => ({ id, first: FILE_PAGE_SIZE, after }),
    [id, after],
  );
  // The page held is kept with where it starts: after a move to another
  // page, the one before stays held until the new one's first push.
  const [{ data }] = useSubscription<
    { torrentFileUpdates: TorrentFilePageData },
    { after: string | null; page: TorrentFilePageData }
  >(
    {
      query: TORRENT_FILE_UPDATES_SUBSCRIPTION,
      variables,
      pause: !visible || connection.isDisconnected,
    },
    (_held, pushed) => ({ after, page: pushed.torrentFileUpdates }),
  );
  return data ? { page: data.page, current: data.after === after } : null;
}

/**
 * How the torrent's pieces are picked, and its files, each with its level,
 * a page of 200 at a time. A level set on one row is sent for that file
 * alone; a level set over the ticked rows is one request naming every one of
 * them, on whichever page each is. What is shown is what the torrent pushes
 * back, never the level just sent.
 */
function FilesBlock({
  torrent,
  onReport,
}: {
  torrent: TorrentData;
  onReport: (message: string) => void;
}) {
  const t = useTranslate();
  const [prioritiesState, setPriorities] = useMutation(
    SET_TORRENT_FILE_PRIORITIES_MUTATION,
  );
  const [sequentialState, setSequential] = useMutation(
    SET_TORRENT_SEQUENTIAL_MUTATION,
  );
  const [firstLastState, setFirstLast] = useMutation(
    SET_TORRENT_FIRST_LAST_PIECE_FIRST_MUTATION,
  );
  const [renameFileState, renameFile] = useMutation(
    RENAME_TORRENT_FILE_MUTATION,
  );
  const [renameFolderState, renameFolder] = useMutation(
    RENAME_TORRENT_FOLDER_MUTATION,
  );
  // The draft of a file's new path, or of a folder's, while its editor is
  // open; the file page pushes the names once they change.
  const [renamingFile, setRenamingFile] = useState<{
    file: TorrentFileData;
    path: string;
  } | null>(null);
  const [renamingFolder, setRenamingFolder] = useState<{
    from: string;
    to: string;
  } | null>(null);
  // Where each page shown so far starts: the first at the top, each after it
  // where the one before said the next begins. The last is the page shown.
  const [starts, setStarts] = useState<readonly (string | null)[]>([null]);
  const pageIndex = starts.length - 1;
  const heldPage = useTorrentFilePage(torrent.id, starts[pageIndex]);
  const filePage = heldPage?.page ?? null;
  const files = filePage?.items ?? [];
  const total = filePage?.totalCount ?? 0;
  const [picked, setPicked] = useState<ReadonlySet<number>>(() => new Set());
  // Only files the torrent has count as ticked; a tick may be on any page.
  const pickedIndexes = [...picked].filter((index) => index < total);
  const allPicked = total > 0 && pickedIndexes.length === total;
  // The folders the page's files name, the ones a folder rename offers.
  const folders = useMemo(
    () => fileFolders((filePage?.items ?? []).map((file) => file.path)),
    [filePage],
  );

  // The torrent and its files push the change; nothing is read again here.
  const settle = (result: { error?: TorrentActionError }) => {
    if (result.error) {
      onReport(torrentErrorText(result.error));
      return false;
    }
    return true;
  };

  const prioritize = (
    indexes: readonly number[],
    priority: TorrentFilePriority,
  ) =>
    setPriorities({
      id: torrent.id,
      priorities: indexes.map((index) => ({ index, priority })),
    }).then(settle);

  const prioritizePicked = (value: string) => {
    if (!isPriority(value)) return;
    void prioritize(pickedIndexes, value).then((done) => {
      if (done) setPicked(new Set());
    });
  };

  const pick = (index: number) =>
    setPicked((current) => {
      const next = new Set(current);
      if (next.has(index)) {
        next.delete(index);
      } else {
        next.add(index);
      }
      return next;
    });

  const levels = (Object.keys(PRIORITY_KEYS) as TorrentFilePriority[]).map(
    (value) => ({
      value,
      label: t(PRIORITY_KEYS[value]),
    }),
  );

  const toggles = [
    {
      label: t("next.torrent.sequential"),
      checked: torrent.sequential,
      busy: sequentialState.fetching,
      set: (sequential: boolean) =>
        void setSequential({ id: torrent.id, sequential }).then(settle),
    },
    {
      label: t("next.torrent.firstLastPieceFirst"),
      checked: torrent.firstLastPieceFirst,
      busy: firstLastState.fetching,
      set: (firstLastPieceFirst: boolean) =>
        void setFirstLast({ id: torrent.id, firstLastPieceFirst }).then(settle),
    },
  ];

  const heading =
    "truncate font-wv-mono text-[10.5px] uppercase tracking-[0.12em] text-wv-note";
  const unpacked = useUnpackedFiles(torrent, onReport);
  const nextCursor = filePage?.nextCursor ?? null;
  // The unpacked files follow the torrent's own, after its last page.
  const lastPage = nextCursor === null;
  const firstShown = pageIndex * FILE_PAGE_SIZE;

  return (
    <DetailBlock
      id="torrent-files"
      title={t("next.common.files")}
      note={countLabel(t, "next.job.fileCount", total)}
    >
      {toggles.map((toggle) => (
        <GridRow
          key={toggle.label}
          columns={LIMIT_COLUMNS}
          gap={14}
          className="min-h-[46px] border-t border-wv-hairline"
        >
          <span className="min-w-0 truncate text-[12.5px] text-wv-fg">
            {toggle.label}
          </span>
          <Toggle
            label={toggle.label}
            checked={toggle.checked}
            disabled={toggle.busy}
            onChange={toggle.set}
          />
        </GridRow>
      ))}
      {folders.length > 0 ? (
        <GridRow
          columns={LIMIT_COLUMNS}
          gap={14}
          className="min-h-[46px] border-t border-wv-hairline"
        >
          <span className="min-w-0 truncate text-[12.5px] text-wv-fg">
            {t("next.torrent.folders")}
          </span>
          <SecondaryButton
            size="compact"
            testId={torrentIds.folderRename}
            disabled={renameFolderState.fetching}
            onClick={() =>
              setRenamingFolder({ from: folders[0], to: folders[0] })
            }
          >
            {t("next.torrent.renameFolder")}
          </SecondaryButton>
        </GridRow>
      ) : null}
      {torrent.unpacking ? (
        <GridRow
          testId={torrentIds.unpacking}
          columns={LIMIT_COLUMNS}
          gap={14}
          className="min-h-[46px] border-t border-wv-hairline"
          title={torrent.unpacking.reason ?? undefined}
        >
          <span className="min-w-0 truncate text-[12.5px] text-wv-fg">
            {t("next.torrent.unpacking")}
          </span>
          <span className="min-w-0 truncate text-right text-[12.5px] text-wv-muted">
            {torrent.unpacking.reason
              ? `${t(UNPACK_KEYS[torrent.unpacking.result])}: ${torrent.unpacking.reason}`
              : t(UNPACK_KEYS[torrent.unpacking.result])}
          </span>
        </GridRow>
      ) : null}
      {files.length === 0 ? (
        <span className="border-t border-wv-hairline pt-3 text-[12.5px] text-wv-muted">
          {EM_DASH}
        </span>
      ) : (
        <>
          <GridRow
            columns={FILE_COLUMNS}
            gap={14}
            className="h-[38px] border-t border-wv-hairline"
          >
            <CheckBox
              label={t("next.torrent.selectFiles")}
              checked={allPicked}
              className="wv-touch:min-h-11 wv-touch:w-full"
              onChange={() =>
                setPicked(
                  allPicked
                    ? new Set()
                    : new Set(
                        Array.from({ length: total }, (_, index) => index),
                      ),
                )
              }
            />
            {pickedIndexes.length === 0 ? (
              <span className={heading}>{t("table.name")}</span>
            ) : (
              <BulkCluster
                count={pickedIndexes.length}
                onClear={() => setPicked(new Set())}
              >
                <BulkMenu
                  label={t("next.downloads.setPriority")}
                  options={levels}
                  onSelect={prioritizePicked}
                  disabled={prioritiesState.fetching}
                >
                  {t("next.downloads.setPriority")}
                </BulkMenu>
              </BulkCluster>
            )}
            <span className={`hidden text-right sm:block ${heading}`}>
              {t("table.size")}
            </span>
            <span className={`text-right max-sm:hidden ${heading}`}>
              {t("table.progress")}
            </span>
            <span className={heading}>{t("table.priority")}</span>
          </GridRow>
          {files.map((file) => (
            <GridRow
              key={file.index}
              testId={torrentIds.file}
              columns={FILE_COLUMNS}
              gap={14}
              selected={picked.has(file.index)}
              className="h-[38px] border-t border-wv-hairline wv-touch:h-auto wv-touch:min-h-[52px] wv-touch:py-1"
              title={
                file.path === file.originalPath
                  ? file.path
                  : `${file.path}\n${t("next.torrent.originalPath", { path: file.originalPath })}`
              }
            >
              <CheckBox
                label={t("next.common.selectItem", { name: file.path })}
                checked={picked.has(file.index)}
                onChange={() => pick(file.index)}
                className="max-sm:col-start-1 max-sm:row-span-2 max-sm:row-start-1 wv-touch:min-h-11 wv-touch:w-full"
              />
              <span className="flex min-w-0 items-center gap-1 max-sm:contents wv-touch:[&>button]:col-start-2 wv-touch:[&>button]:row-start-2 wv-touch:[&>button]:size-11 wv-touch:[&>button]:justify-self-end">
                <span
                  data-testid={torrentIds.filePath}
                  className="min-w-0 truncate font-wv-mono text-[12px] text-wv-fg max-sm:col-start-2 max-sm:row-start-1 wv-touch:whitespace-normal wv-touch:[overflow-wrap:anywhere]"
                >
                  {file.path}
                </span>
                <RowIconButton
                  icon="edit"
                  label={t("next.torrent.renameFile", { name: file.path })}
                  testId={torrentIds.fileRename(file.index)}
                  disabled={renameFileState.fetching}
                  onClick={() => setRenamingFile({ file, path: file.path })}
                />
              </span>
              <span className="hidden text-right font-wv-mono text-[12px] text-wv-muted sm:block">
                {formatSize(file.length)}
              </span>
              <span
                data-testid={torrentIds.fileProgress}
                className="text-right font-wv-mono max-sm:col-start-2 max-sm:row-start-2 max-sm:text-left text-[12px] text-wv-muted"
              >
                {`${(file.progress * 100).toFixed(1)}%`}
              </span>
              <Select
                label={t("next.torrent.filePriority", { name: file.path })}
                value={file.priority}
                options={levels}
                disabled={prioritiesState.fetching}
                onChange={(priority) => void prioritize([file.index], priority)}
                className="h-[28px] w-full min-w-0 text-[12.5px] max-sm:col-start-3 max-sm:row-span-2 max-sm:row-start-1"
              />
            </GridRow>
          ))}
          {total > FILE_PAGE_SIZE ? (
            <div className="flex items-center justify-end gap-3 border-t border-wv-hairline pt-3">
              <span
                data-testid={torrentIds.fileRange}
                className="font-wv-mono text-[11.5px] whitespace-nowrap text-wv-muted"
              >
                {t("next.pagination.range", {
                  from: formatCount(firstShown + 1),
                  to: formatCount(firstShown + files.length),
                  total: formatCount(total),
                })}
              </span>
              <SecondaryButton
                size="compact"
                testId={torrentIds.filePrevious}
                disabled={pageIndex === 0}
                onClick={() => setStarts(starts.slice(0, -1))}
              >
                {t("action.previous")}
              </SecondaryButton>
              <SecondaryButton
                size="compact"
                testId={torrentIds.fileNext}
                // Until the page asked for arrives, the cursor held is the
                // one before's: following it would repeat or skip a page.
                disabled={nextCursor === null || !heldPage?.current}
                onClick={() => setStarts([...starts, nextCursor])}
              >
                {t("action.next")}
              </SecondaryButton>
            </div>
          ) : null}
          {lastPage
            ? unpacked.files.map((file) => (
                <GridRow
                  key={`unpacked:${file.path}`}
                  testId={torrentIds.unpackedFile}
                  columns={FILE_COLUMNS}
                  gap={14}
                  className="h-[38px] border-t border-wv-hairline wv-touch:h-auto wv-touch:min-h-[52px] wv-touch:py-1"
                  title={file.path}
                >
                  <span className="max-sm:row-span-2" />
                  <span
                    data-testid={torrentIds.filePath}
                    className="min-w-0 truncate font-wv-mono text-[12px] text-wv-fg wv-touch:whitespace-normal wv-touch:[overflow-wrap:anywhere]"
                  >
                    {file.path}
                  </span>
                  <span className="hidden text-right font-wv-mono text-[12px] text-wv-muted sm:block">
                    {formatSize(file.length)}
                  </span>
                  <span
                    data-testid={torrentIds.fileProgress}
                    className="text-right font-wv-mono text-[12px] text-wv-muted max-sm:col-start-2 max-sm:row-start-2 max-sm:text-left"
                  >
                    100.0%
                  </span>
                  <span className="truncate text-[12.5px] text-wv-muted max-sm:col-start-3 max-sm:row-span-2 max-sm:row-start-1">
                    {t("next.torrent.unpacked")}
                  </span>
                </GridRow>
              ))
            : null}
          {lastPage && unpacked.more !== null ? (
            <div className="flex justify-center border-t border-wv-hairline pt-[9px]">
              <SecondaryButton
                size="compact"
                testId={torrentIds.unpackedMore}
                disabled={unpacked.loading}
                onClick={unpacked.more}
              >
                {t("next.job.showMore")}
              </SecondaryButton>
            </div>
          ) : null}
        </>
      )}
      <RecordEditor
        open={renamingFile !== null}
        title={t("next.torrent.renameFileTitle")}
        note={renamingFile?.file.path}
        busy={renameFileState.fetching}
        saveDisabled={renamingFile === null || renamingFile.path.trim() === ""}
        sections={
          renamingFile === null
            ? []
            : [
                {
                  id: "file",
                  title: t("next.torrent.renameFileTitle"),
                  fields: [
                    {
                      id: "path",
                      label: t("next.torrent.path"),
                      under:
                        renamingFile.file.path ===
                        renamingFile.file.originalPath
                          ? undefined
                          : t("next.torrent.originalPath", {
                              path: renamingFile.file.originalPath,
                            }),
                      control: {
                        kind: "text" as const,
                        value: renamingFile.path,
                        mono: true,
                        onChange: (path: string) =>
                          setRenamingFile((draft) =>
                            draft ? { ...draft, path } : draft,
                          ),
                      },
                    },
                  ],
                },
              ]
        }
        extraActions={
          renamingFile !== null &&
          renamingFile.file.path !== renamingFile.file.originalPath ? (
            <SecondaryButton
              className="mr-auto"
              onClick={() =>
                setRenamingFile((draft) =>
                  draft ? { ...draft, path: draft.file.originalPath } : draft,
                )
              }
            >
              {t("next.torrent.useOriginalPath")}
            </SecondaryButton>
          ) : null
        }
        onDismiss={() => setRenamingFile(null)}
        onSave={() => {
          if (renamingFile === null) return;
          const { file, path } = renamingFile;
          void renameFile({
            id: torrent.id,
            index: file.index,
            path: path.trim(),
          }).then((result) => {
            if (settle(result)) setRenamingFile(null);
          });
        }}
      />
      <RecordEditor
        open={renamingFolder !== null}
        title={t("next.torrent.renameFolder")}
        busy={renameFolderState.fetching}
        saveDisabled={
          renamingFolder === null ||
          renamingFolder.to.trim() === "" ||
          renamingFolder.to.trim() === renamingFolder.from
        }
        sections={
          renamingFolder === null
            ? []
            : [
                {
                  id: "folder",
                  title: t("next.torrent.renameFolder"),
                  fields: [
                    {
                      id: "from",
                      label: t("next.torrent.folder"),
                      control: {
                        kind: "select" as const,
                        value: renamingFolder.from,
                        options: folders.map((folder) => ({
                          value: folder,
                          label: folder,
                        })),
                        onChange: (from: string) =>
                          setRenamingFolder({ from, to: from }),
                      },
                    },
                    {
                      id: "to",
                      label: t("next.torrent.path"),
                      control: {
                        kind: "text" as const,
                        value: renamingFolder.to,
                        mono: true,
                        onChange: (to: string) =>
                          setRenamingFolder((draft) =>
                            draft ? { ...draft, to } : draft,
                          ),
                      },
                    },
                  ],
                },
              ]
        }
        onDismiss={() => setRenamingFolder(null)}
        onSave={() => {
          if (renamingFolder === null) return;
          const { from, to } = renamingFolder;
          void renameFolder({ id: torrent.id, from, to: to.trim() }).then(
            (result) => {
              if (settle(result)) setRenamingFolder(null);
            },
          );
        }}
      />
    </DetailBlock>
  );
}

const UNPACK_KEYS: Record<TorrentUnpackResult, string> = {
  WHOLE: "next.torrent.unpackWhole",
  PART: "next.torrent.unpackPart",
  FAILED: "next.torrent.unpackFailed",
  REFUSED: "next.torrent.unpackRefused",
};

/** A page of the files a torrent's unpacking placed beside its own. */
interface UnpackedFilePage {
  items: TorrentUnpackedFileData[];
  nextCursor: string | null;
}

interface UnpackedFilesAnswer {
  torrent: {
    id: number;
    unpacking: { files: UnpackedFilePage } | null;
  } | null;
}

/**
 * The files a torrent's unpacking placed beside its own, read only once its
 * unpacking is over and again when how it came out changes: the first 100,
 * and each further 100 on asking. Pages asked for belong to the first page
 * they continue, so a fresh read of it drops them.
 */
function useUnpackedFiles(
  torrent: TorrentData,
  onReport: (message: string) => void,
): {
  files: TorrentUnpackedFileData[];
  /** Reads the next page; null when there is none. */
  more: (() => void) | null;
  loading: boolean;
} {
  const client = useClient();
  const result = torrent.unpacking?.result ?? null;
  const [{ data }, reread] = useQuery<UnpackedFilesAnswer>({
    query: TORRENT_UNPACKED_FILES_QUERY,
    variables: { id: torrent.id, first: UNPACKED_PAGE_SIZE },
    pause: result === null,
    requestPolicy: "network-only",
  });
  // The read that starts with the query covers the first result; only a
  // change from one result to another is read again.
  const readFor = useRef(result);
  useEffect(() => {
    const before = readFor.current;
    readFor.current = result;
    if (rereadOnChange(before, result)) {
      reread({ requestPolicy: "network-only" });
    }
  }, [result, reread]);
  const first = data?.torrent?.unpacking?.files ?? null;
  const [later, setLater] = useState<{
    first: UnpackedFilePage;
    files: TorrentUnpackedFileData[];
    nextCursor: string | null;
  } | null>(null);
  const [loading, setLoading] = useState(false);
  if (result === null || first === null) {
    return { files: [], more: null, loading };
  }
  const held = later !== null && later.first === first ? later : null;
  const nextCursor = held === null ? first.nextCursor : held.nextCursor;
  const more = async () => {
    if (nextCursor === null) return;
    setLoading(true);
    const answer = await client
      .query<UnpackedFilesAnswer>(
        TORRENT_UNPACKED_FILES_QUERY,
        { id: torrent.id, first: UNPACKED_PAGE_SIZE, after: nextCursor },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    setLoading(false);
    if (answer.error) {
      onReport(torrentErrorText(answer.error));
      return;
    }
    const page = answer.data?.torrent?.unpacking?.files;
    if (!page) return;
    setLater((previous) => ({
      first,
      files: [
        ...(previous !== null && previous.first === first
          ? previous.files
          : []),
        ...page.items,
      ],
      nextCursor: page.nextCursor,
    }));
  };
  return {
    files: held === null ? first.items : [...first.items, ...held.files],
    more: nextCursor === null ? null : () => void more(),
    loading,
  };
}

/** A torrent job's own blocks on the job's screen: its transfer, its limits, its information, how it seeds, its trackers, its peers and its files. */
export function TorrentDetail({
  torrent,
  onReport,
}: {
  torrent: TorrentData;
  onReport: (message: string) => void;
}) {
  const t = useTranslate();
  const [seedingState, setTorrentSeeding] = useMutation(
    SET_TORRENT_SEEDING_MUTATION,
  );
  const [editing, setEditing] = useState<SeedingPolicy | null>(null);
  const routeName = useTorrentRouteName(torrent.routeKey);

  const saveSeeding = (seeding: SeedingPolicy | null) => {
    void setTorrentSeeding({
      id: torrent.id,
      seeding: seeding === null ? null : seedingInput(seeding),
    }).then((result) => {
      if (result.error) {
        onReport(torrentErrorText(result.error));
        return;
      }
      setEditing(null);
    });
  };

  return (
    <>
      <DetailBlock
        id="transfer"
        title={t("next.torrent.transfer")}
        note={transferNote(t, torrent)}
      >
        <GeneralGrid fields={transferFields(t, torrent)} />
      </DetailBlock>

      <LimitsBlock key={torrent.id} torrent={torrent} onReport={onReport} />

      <DetailBlock id="information" title={t("next.torrent.information")}>
        <GeneralGrid fields={informationFields(t, torrent, routeName)}>
          {torrent.crossSeedOf === null ? null : (
            <CrossSeedSource id={torrent.crossSeedOf} />
          )}
          {torrent.crossSeedUsenetJobId === null ? null : (
            <CrossSeedUsenetJob id={torrent.crossSeedUsenetJobId} />
          )}
        </GeneralGrid>
      </DetailBlock>

      <CrossSeedsBlock key={`cross-seeds-${torrent.id}`} id={torrent.id} />

      <DetailBlock
        id="seeding"
        title={t("next.torrents.seeding")}
        note={torrent.seedingGoalLeft ?? undefined}
        right={
          <SmallAction
            tone="accent"
            testId={torrentIds.seedingOverride}
            onClick={() => setEditing(seedingFrom(torrent.seedingOverride))}
          >
            {t("next.torrent.overrideSeeding")}
          </SmallAction>
        }
      >
        <div
          className="grid gap-x-4 gap-y-[13px]"
          style={{
            gridTemplateColumns: "repeat(auto-fit, minmax(140px, 1fr))",
          }}
        >
          {seedingRows(t, torrent).map((row) => (
            <Field
              key={row.term}
              label={row.label}
              value={
                <>
                  <span data-testid={torrentIds.seedingTerm(row.term)}>
                    {row.value}
                  </span>
                  <span
                    data-testid={torrentIds.seedingLevel(row.term, row.level)}
                    className="ml-[6px] text-wv-muted"
                  >
                    {levelText(t, torrent, row.level)}
                  </span>
                </>
              }
            />
          ))}
        </div>
      </DetailBlock>

      <TrackersBlock torrent={torrent} onReport={onReport} />

      <PeersBlock torrent={torrent} onReport={onReport} />

      <FilesBlock torrent={torrent} onReport={onReport} />

      <RecordEditor
        open={editing !== null}
        testId={testIds.dialog("torrent-seeding")}
        title={t("next.torrent.overrideSeeding")}
        note={torrent.name}
        busy={seedingState.fetching}
        onSave={() =>
          saveSeeding(
            editing === null || seedingInherits(editing) ? null : editing,
          )
        }
        onDismiss={() => setEditing(null)}
        extraActions={
          <SecondaryButton
            disabled={seedingState.fetching || torrent.seedingOverride === null}
            onClick={() => saveSeeding(null)}
          >
            {t("next.torrent.useInherited")}
          </SecondaryButton>
        }
        sections={
          editing === null
            ? []
            : [
                {
                  id: "seeding",
                  title: t("next.torrents.seeding"),
                  fields: seedingFields(t, editing, setEditing, {
                    inherits: true,
                    idPrefix: "torrent-seeding",
                  }),
                },
              ]
        }
      />
    </>
  );
}
