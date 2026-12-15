// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMemo, useState } from "react";
import { useLocation, useNavigate } from "react-router";
import { SAVE_ROUTE } from "@/graphql/networking";
import { useTranslate } from "@/lib/context/translate-context";
import {
  closedPath,
  isTorrentConsumer,
  routeInput,
  routeProblem,
  type NetworkFlow,
  type NetworkRoute,
} from "@/lib/networking";
import { SYSTEM_DNS_PROFILE_ID, dnsRouteProblem } from "@/lib/dns";
import { cn } from "@/lib/utils";
import { networkIds, testIds } from "@/next/testids";
import { Dialog } from "../../components/Dialog";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { Icon } from "../../components/icons";
import { Cell } from "../../components/rows";
import {
  SettingsBlocks,
  type SettingsBlock,
} from "../../pages/settings/framework";
import {
  defaultRoute,
  speedPage,
  type Consumer,
  type NetworkingAction,
  type NetworkingData,
} from "./data";
import { useRouteDnsProfiles } from "./dns-choices";
import { consumerState, consumerType, TYPE_KEYS } from "./flow-facts";
import { RouteEditor } from "./RouteEditor";
import { stateColor, stateLabel, StatusMark } from "./presentation";
import { RecordStatus } from "../../components/cards";
import { PhoneSortChip } from "../../components/phone-chips";
import { useTouchLayout } from "../../components/use-touch-layout";
import { TestViaDialog } from "./TestViaDialog";

type SortColumn = "name" | "type";
type Sort = { column: SortColumn; descending: boolean };

/** A header the table sorts by: a click sorts by it, a second click turns it around. */
function SortHeader({
  label,
  column,
  sort,
  onSort,
}: {
  label: string;
  column: SortColumn;
  sort: Sort;
  onSort: (column: SortColumn) => void;
}) {
  const active = sort.column === column;
  return (
    <button
      type="button"
      aria-pressed={active}
      onClick={() => onSort(column)}
      className={cn(
        "flex cursor-pointer items-center gap-1 uppercase hover:text-wv-strong",
        active && "text-wv-strong",
      )}
    >
      {label}
      <Icon
        name={active ? (sort.descending ? "moveDown" : "moveUp") : "priority"}
        size={11}
        className={cn("flex-none", !active && "opacity-50")}
      />
    </button>
  );
}

export function RoutesPage({
  data,
  consumers,
  flow,
  action,
  busy,
}: {
  data: NetworkingData;
  consumers: Consumer[];
  flow: NetworkFlow;
  action: NetworkingAction;
  busy: boolean;
}) {
  const t = useTranslate();
  const location = useLocation();
  const navigate = useNavigate();
  const requested = new URLSearchParams(location.search).get("consumer");
  const preselected =
    consumers.find((consumer) => consumer.key === requested) ?? null;
  const [editing, setEditing] = useState<Consumer | null>(preselected);
  const [sort, setSort] = useState<Sort>({ column: "name", descending: false });
  const touch = useTouchLayout();
  const [sortOpen, setSortOpen] = useState(false);
  const proxyName = (id: number | null) =>
    data.proxyProfiles.find((profile) => profile.id === id)?.name ??
    t("next.networking.proxyNumber", { id: id ?? 0 });
  const poolName = (id: number | null) =>
    data.proxyPools.find((pool) => pool.id === id)?.name ??
    t("next.networking.flow.pool");
  /** How a route's legs go out first: direct, through their first rung, or held by the kill switch. */
  const via = (route: NetworkRoute | null) =>
    (route ?? defaultRoute()).legs
      .map((leg) => {
        if (closedPath(leg.path)) return t("next.networking.killSwitch");
        const rung = leg.path.kind === "DIRECT" ? undefined : leg.path.rungs[0];
        if (!rung) return t("next.networking.route.direct");
        return rung.kind === "CHAIN"
          ? rung.chainIds.map(proxyName).join(" → ")
          : rung.kind === "POOL"
            ? poolName(rung.poolId)
            : proxyName(rung.proxyId);
      })
      .join(" + ");
  const sortOptions = (["name", "type"] as const).flatMap((column) =>
    [false, true].map((descending) => ({
      value: `${column}:${descending ? "desc" : "asc"}`,
      label: `${t(
        column === "name"
          ? "next.networking.routes.consumer"
          : "next.networking.routes.type",
      )} ${descending ? "↓" : "↑"}`,
    })),
  );
  const sortValue = `${sort.column}:${sort.descending ? "desc" : "asc"}`;
  const typeLabel = (consumer: Pick<Consumer, "kind">) =>
    t(TYPE_KEYS[consumerType(consumer.kind)]);
  const sorted = useMemo(() => {
    const byName = (a: Consumer, b: Consumer) => a.name.localeCompare(b.name);
    const byType = (a: Consumer, b: Consumer) =>
      t(TYPE_KEYS[consumerType(a.kind)]).localeCompare(
        t(TYPE_KEYS[consumerType(b.kind)]),
      ) || byName(a, b);
    const order = [...consumers].sort(sort.column === "name" ? byName : byType);
    return sort.descending ? order.reverse() : order;
  }, [consumers, sort, t]);
  const onSort = (column: SortColumn) =>
    setSort((current) => ({
      column,
      descending: current.column === column && !current.descending,
    }));

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "routes",
      title: t("next.networking.routes.title"),
      touchCards: true,
      noteIsHelp: true,
      note: t("next.networking.routes.note"),
      columns: "minmax(0, 1.6fr) minmax(0, 0.8fr) minmax(0, 1fr) 208px",
      headers: [
        <SortHeader
          key="name"
          label={t("next.networking.routes.consumer")}
          column="name"
          sort={sort}
          onSort={onSort}
        />,
        <SortHeader
          key="type"
          label={t("next.networking.routes.type")}
          column="type"
          sort={sort}
          onSort={onSort}
        />,
        t("next.networking.routes.live"),
        "",
      ],
      empty: t("next.networking.routes.empty"),
      onRowClick: (key) => {
        const consumer = consumers.find((candidate) => candidate.key === key);
        if (consumer) {
          setEditing(consumer);
        }
      },
      rows: sorted.map((consumer) => {
        const legs = flow.legs.filter((leg) => leg.consumer === consumer.key);
        const openCount = legs.reduce((sum, leg) => sum + leg.open, 0);
        const state = consumerState(flow, consumer);
        return {
          id: consumer.key,
          searchText: `${consumer.name} ${typeLabel(consumer)}`,
          touch: {
            name: consumer.name,
            status: consumer.sameAsDownload ? (
              t("next.networking.routes.sameAsDownload")
            ) : (
              <RecordStatus color={stateColor(state)}>
                {stateLabel(t, state)}
                {consumer.kind === "SERVER" ||
                consumer.kind === "SERVER_POSTING"
                  ? ` · ${openCount} / ${consumer.cap}`
                  : ""}
              </RecordStatus>
            ),
            lines: [
              consumer.sameAsDownload
                ? typeLabel(consumer)
                : `${typeLabel(consumer)} · ${via(consumer.route)}`,
            ],
            actions: (
              <SecondaryButton
                icon="speedTest"
                onClick={() => void navigate(speedPage(consumer.key))}
              >
                {t("next.networking.speed.title")}
              </SecondaryButton>
            ),
          },
          cells: [
            <Cell key="name" title={consumer.name}>
              {consumer.name}
            </Cell>,
            <Cell key="type" mono className="text-wv-secondary">
              {typeLabel(consumer)}
            </Cell>,
            // A posting route never saved is its server's download route.
            consumer.sameAsDownload ? (
              <Cell key="live" className="text-wv-secondary">
                {t("next.networking.routes.sameAsDownload")}
              </Cell>
            ) : (
              <StatusMark
                key="live"
                state={state}
                label={stateLabel(t, state)}
                detail={
                  consumer.kind === "SERVER" ||
                  consumer.kind === "SERVER_POSTING"
                    ? `${openCount} / ${consumer.cap}`
                    : undefined
                }
              />
            ),
            <span
              key="edit"
              className="ml-auto flex gap-2"
              onClick={(event) => event.stopPropagation()}
            >
              <SecondaryButton
                size="compact"
                icon="speedTest"
                onClick={() => void navigate(speedPage(consumer.key))}
              >
                {t("next.networking.speed.title")}
              </SecondaryButton>
              <SecondaryButton
                size="compact"
                icon="edit"
                onClick={() => setEditing(consumer)}
              >
                {t("next.common.edit")}
              </SecondaryButton>
            </span>,
          ],
        };
      }),
    },
  ];

  return (
    <>
      {touch ? (
        <div className="flex justify-end px-3 pt-2">
          <PhoneSortChip
            open={sortOpen}
            onOpen={setSortOpen}
            label={
              sortOptions.find((option) => option.value === sortValue)!.label
            }
            value={
              sortOptions.find((option) => option.value === sortValue)!.label
            }
            menuLabel={t("next.networking.routes.title")}
            options={sortOptions}
            selected={sortValue}
            onSelect={(value) => {
              const [column, order] = value.split(":");
              setSort({
                column: column as SortColumn,
                descending: order === "desc",
              });
              setSortOpen(false);
            }}
          />
        </div>
      ) : null}
      <SettingsBlocks blocks={blocks} />
      {editing ? (
        <RouteDialog
          key={editing.key}
          data={data}
          consumer={editing}
          flow={flow}
          action={action}
          busy={busy}
          onClose={() => setEditing(null)}
        />
      ) : null}
    </>
  );
}

/**
 * One consumer's route in its editor, mounted while it is open. The
 * routes table opens it, and so does a route leg or an endpoint picked in the
 * network flow.
 */
export function RouteDialog({
  data,
  consumer,
  flow,
  action,
  busy,
  onClose,
}: {
  data: NetworkingData;
  consumer: Consumer;
  flow: NetworkFlow;
  action: NetworkingAction;
  busy: boolean;
  onClose: () => void;
}) {
  const t = useTranslate();
  // A posting route never saved starts from the download route it follows.
  const [route, setRoute] = useState<NetworkRoute>(
    consumer.route ??
      (consumer.sameAsDownload
        ? data.servers.find((server) => server.id === consumer.id)?.routing
        : null) ??
      defaultRoute(),
  );
  const [error, setError] = useState<string | null>(null);
  const [testing, setTesting] = useState(false);
  const dnsProfiles = useRouteDnsProfiles();

  const save = async () => {
    const failure = await action(SAVE_ROUTE, {
      kind: consumer.kind,
      id: consumer.id,
      input: routeInput(route),
    });
    if (failure) {
      setError(failure);
    } else {
      onClose();
    }
  };

  const problem = routeProblem(route, {
    egresses: data.egressInterfaces,
    pools: data.proxyPools,
    kind: consumer.kind,
  });
  const dnsProblem = dnsRouteProblem(
    route,
    dnsProfiles?.find(
      (choice) => choice.id === (route.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID),
    ),
    { proxies: data.proxyProfiles, pools: data.proxyPools },
  );

  return (
    <Dialog
      open
      testId={testIds.dialog("route")}
      title={t("next.networking.routes.editorTitle", { name: consumer.name })}
      note={t(TYPE_KEYS[consumerType(consumer.kind)])}
      width={720}
      onDismiss={onClose}
      footer={
        <>
          {isTorrentConsumer(consumer.kind) ? (
            <SecondaryButton
              icon="test"
              disabled={problem !== null}
              onClick={() => setTesting(true)}
            >
              {t("next.networking.testVia.title")}
            </SecondaryButton>
          ) : null}
          <SecondaryButton onClick={onClose}>
            {t("action.cancel")}
          </SecondaryButton>
          <PrimaryButton
            icon="save"
            disabled={busy || problem !== null || dnsProblem !== null}
            testId={networkIds.routeSave}
            onClick={() => void save()}
          >
            {busy ? t("settings.saving") : t("next.networking.routes.save")}
          </PrimaryButton>
        </>
      }
    >
      <div className="px-4 py-5 sm:px-6">
        <RouteEditor
          value={route}
          onChange={setRoute}
          egresses={data.egressInterfaces}
          profiles={data.proxyProfiles}
          pools={data.proxyPools}
          cap={consumer.cap}
          kind={consumer.kind}
          status={flow.legs.filter((leg) => leg.consumer === consumer.key)}
          dnsProfiles={dnsProfiles}
        />
      </div>
      {error ? (
        <div
          role="alert"
          data-testid={networkIds.routeError}
          className="flex-none border-t border-wv-hairline px-4 py-4 text-[12.5px] text-wv-error-text sm:px-6"
        >
          {error}
        </div>
      ) : null}
      {testing && isTorrentConsumer(consumer.kind) ? (
        <TestViaDialog
          subject={null}
          route={route}
          torrent={consumer.kind}
          onClose={() => setTesting(false)}
        />
      ) : null}
    </Dialog>
  );
}
