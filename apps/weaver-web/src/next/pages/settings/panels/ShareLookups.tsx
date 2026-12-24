// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useEffectEvent, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import {
  outcomeKey,
  smbAddress,
  type SmbHostSharesInput,
  type SmbServerFound,
} from "@/lib/smb-shares";
import { SecondaryButton } from "../../../components/controls";
import { Dialog } from "../../../components/Dialog";
import { Cell, GridHeader, GridRow } from "../../../components/rows";
import { settingsIds, testIds } from "../../../testids";
import { useHostShares, useServerSearch } from "./share-operations";

function Line({ failed, children }: { failed?: boolean; children: ReactNode }) {
  return (
    <div
      role={failed ? "alert" : "status"}
      className={`flex flex-none items-center gap-3 px-4 py-4 text-[12.5px] sm:px-6 ${failed ? "text-wv-error-text" : "text-wv-muted"}`}
    >
      {children}
    </div>
  );
}

const SERVER_COLUMNS = "minmax(0, 1fr) minmax(0, 1fr) minmax(0, 0.8fr)";

/** The SMB servers that answer on the local network, as they answer. */
export function FindServersDialog({
  onChoose,
  onDismiss,
}: {
  onChoose: (server: SmbServerFound) => void;
  onDismiss: () => void;
}) {
  const t = useTranslate();
  const { search, failure, waiting, find } = useServerSearch();

  const servers = search?.servers ?? [];
  const outcome = search?.outcome ?? null;
  return (
    <Dialog
      open
      title={t("next.shares.findServers")}
      width={620}
      testId={testIds.dialog("share-servers")}
      onDismiss={onDismiss}
      footer={
        <>
          <SecondaryButton
            icon="search"
            disabled={waiting}
            onClick={() => void find()}
          >
            {t("next.shares.findServers")}
          </SecondaryButton>
          <SecondaryButton onClick={onDismiss}>
            {t("action.cancel")}
          </SecondaryButton>
        </>
      }
    >
      <GridHeader
        columns={SERVER_COLUMNS}
        cells={[
          t("next.categories.name"),
          t("next.providers.host"),
          t("next.shares.domain"),
        ]}
      />
      {servers.map((server) => {
        const addresses = server.addresses
          .map((host) => smbAddress({ host, port: server.port }))
          .join(", ");
        return (
          <GridRow
            key={server.id}
            columns={SERVER_COLUMNS}
            testId={settingsIds.shareServer(server.id)}
            className="min-h-[40px] border-b border-wv-hairline px-4 sm:px-[22px] wv-touch:min-h-11"
            onClick={() => onChoose(server)}
          >
            <Cell>{server.name ?? "—"}</Cell>
            <Cell mono title={addresses}>
              {addresses || "—"}
            </Cell>
            <Cell className="text-wv-secondary">
              {server.domain ?? server.workgroup ?? "—"}
            </Cell>
          </GridRow>
        );
      })}
      {failure === null ? null : <Line failed>{failure}</Line>}
      {waiting ? (
        <Line>
          <LoadingMark className="h-5" />
          {t("next.shares.searching")}
        </Line>
      ) : null}
      {outcome !== null && outcome !== "OK" ? (
        <Line failed>{t(outcomeKey(outcome))}</Line>
      ) : null}
      {outcome === "OK" && servers.length === 0 ? (
        <Line>{t("next.shares.noServers")}</Line>
      ) : null}
      {search && search.dropped > 0 ? (
        <Line>{t("next.shares.dropped", { count: search.dropped })}</Line>
      ) : null}
    </Dialog>
  );
}

/** The shares of a server, as the account in the form sees them. */
export function HostSharesDialog({
  input,
  onChoose,
  onDismiss,
}: {
  input: SmbHostSharesInput;
  onChoose: (share: string) => void;
  onDismiss: () => void;
}) {
  const t = useTranslate();
  const { answer, failure, list } = useHostShares();
  const listOnOpen = useEffectEvent(() => void list(input));
  useEffect(() => listOnOpen(), []);

  return (
    <Dialog
      open
      title={t("next.shares.chooseShare")}
      width={440}
      testId={testIds.dialog("share-choose")}
      onDismiss={onDismiss}
      footer={
        <SecondaryButton onClick={onDismiss}>
          {t("action.cancel")}
        </SecondaryButton>
      }
    >
      {failure !== null ? (
        <Line failed>{failure}</Line>
      ) : answer === null ? (
        <Line>
          <LoadingMark className="h-5" />
          {t("next.common.loading")}
        </Line>
      ) : answer.outcome !== "OK" ? (
        <Line failed>{t(outcomeKey(answer.outcome))}</Line>
      ) : answer.shares.length === 0 ? (
        <Line>{t("next.shares.noShares")}</Line>
      ) : (
        answer.shares.map((share) => (
          <GridRow
            key={share}
            columns="minmax(0, 1fr)"
            testId={settingsIds.shareListed(share)}
            className="min-h-[40px] flex-none border-b border-wv-hairline px-4 sm:px-[22px] wv-touch:min-h-11"
            onClick={() => onChoose(share)}
          >
            <Cell mono>{share}</Cell>
          </GridRow>
        ))
      )}
    </Dialog>
  );
}
