// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useMemo, useState, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import type { NetworkFlow as Flow } from "@/lib/networking";
import { DetailBlock, Eyebrow } from "../../components/chrome";
import { useTouchLayout } from "../../components/use-touch-layout";
import { useNetworkingWorkspace, type Consumer } from "./data";
import { useFlowDns } from "./dns-choices";
import { type FlowTarget } from "./NetworkFlow";
import { FlowPreview } from "./FlowPreview";

const ownerKey = (owner: Pick<Consumer, "kind" | "id">) =>
  `${owner.kind}:${owner.id}`;

/**
 * A job's own routes: the live connection flow cut down to the routes the job
 * leaves on, drawn small in its panel. Picking the drawing opens it full size,
 * where every box opens its editor as on the networking overview; with one
 * route, Edit route opens that route's editor straight away.
 *
 * On touch each route is its card, as on the networking overview, at the
 * width the page gives it.
 *
 * Nothing is read until the job's routes are known, and a reader who may not
 * see the networking settings gets no panel.
 */
export function JobRouteFlow({
  routes,
  title,
  onReport,
  proxyEditor,
}: {
  /**
   * What owns the routes the job leaves on: a torrent's route, or the servers
   * that served a usenet job. Empty for a usenet job none has served yet:
   * every server's route is drawn.
   */
  routes: Pick<Consumer, "kind" | "id">[];
  /** The job's name, as the enlarged view's note. */
  title: string;
  onReport: (message: string) => void;
  proxyEditor: (
    id: number,
    onClose: () => void,
    onChanged: () => void,
  ) => ReactNode;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const workspace = useNetworkingWorkspace("overview");
  const { data, error, flow, consumers, message } = workspace;
  // Where each leg's names are looked up, and what answers them. Read once the
  // networking settings are, so a reader who may not see them asks for nothing.
  const flowDns = useFlowDns(!data);
  const [editing, setEditing] = useState<FlowTarget | null>(null);

  const routeKey = routes.map(ownerKey).join("\n");
  // A usenet job that no server has served yet may leave on any of them.
  const shown = useMemo(() => {
    if (routeKey === "")
      return consumers.filter((consumer) => consumer.kind === "SERVER");
    const wanted = new Set(routeKey.split("\n"));
    return consumers.filter((consumer) => wanted.has(ownerKey(consumer)));
  }, [consumers, routeKey]);
  const shownFlow = useMemo<Flow>(() => {
    const wanted = new Set(shown.map((consumer) => consumer.key));
    return {
      ...flow,
      legs: flow.legs.filter((leg) => wanted.has(leg.consumer)),
    };
  }, [flow, shown]);

  // What an edit made of it goes to the page's status bar.
  useEffect(() => {
    if (message !== null) onReport(message);
  }, [message, onReport]);

  if (error || !data || shown.length === 0) {
    return null;
  }
  const only = shown.length === 1 ? shown[0]! : null;
  const preview = (
    <FlowPreview
      workspace={{ ...workspace, data }}
      dns={flowDns}
      flow={shownFlow}
      consumers={shown}
      note={title}
      editing={editing}
      onEdit={setEditing}
      proxyEditor={proxyEditor}
      touch={touch}
    />
  );

  if (touch) {
    return (
      <section
        id="network"
        aria-label={t("next.job.network")}
        className="flex min-w-0 flex-none flex-col [&>:last-child>:first-child]:mt-0"
      >
        <div className="flex min-h-11 items-center gap-3 pr-3 pl-7">
          <Eyebrow tone="rail">{t("next.job.network")}</Eyebrow>
          {only ? (
            <button
              type="button"
              className="ml-auto flex min-h-11 cursor-pointer items-center px-4 font-wv-mono text-[13px] text-wv-secondary active:text-wv-fg"
              onClick={() => setEditing({ kind: "route", consumer: only.key })}
            >
              {t("next.job.editRoute")}
            </button>
          ) : null}
        </div>
        {preview}
      </section>
    );
  }

  return (
    <DetailBlock
      id="network"
      title={t("next.job.network")}
      tone="panel"
      bodyClassName="gap-[11px]"
      right={
        only ? (
          <button
            type="button"
            className="cursor-pointer text-wv-dim hover:text-wv-fg"
            onClick={() => setEditing({ kind: "route", consumer: only.key })}
          >
            {t("next.job.editRoute")}
          </button>
        ) : undefined
      }
    >
      {preview}
    </DetailBlock>
  );
}
