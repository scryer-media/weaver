// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useCallback,
  useEffect,
  useEffectEvent,
  useState,
  type ReactNode,
} from "react";
import { useClient } from "urql";
import {
  FIND_SMB_SERVERS_MUTATION,
  SMB_HOST_SHARES_MUTATION,
  SMB_SERVER_SEARCH_QUERY,
} from "@/graphql/shares";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import { usePageVisible } from "@/lib/page-visible";
import { refusalMessage } from "@/lib/refusal";
import {
  outcomeKey,
  type SmbHostShares,
  type SmbHostSharesInput,
  type SmbServerFound,
  type SmbServerSearch,
} from "@/lib/smb-shares";
import { SecondaryButton } from "../../../components/controls";
import { Dialog } from "../../../components/Dialog";
import { Cell, GridHeader, GridRow } from "../../../components/rows";
import { settingsIds, testIds } from "../../../testids";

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
  const client = useClient();
  const visible = usePageVisible();
  const [search, setSearch] = useState<SmbServerSearch | null>(null);
  const [failure, setFailure] = useState<string | null>(null);

  const find = useCallback(async () => {
    setFailure(null);
    const answer = await client
      .mutation<{
        findSmbServers: SmbServerSearch;
      }>(FIND_SMB_SERVERS_MUTATION, {})
      .toPromise();
    if (answer.error) {
      setFailure(refusalMessage(t, answer.error));
    } else {
      setSearch(answer.data?.findSmbServers ?? null);
    }
  }, [client, t]);

  const findOnOpen = useEffectEvent(() => void find());
  useEffect(() => findOnOpen(), []);

  // Read again once a second while it runs, as a speed test is.
  const running = search?.state === "RUNNING";
  useEffect(() => {
    if (!running || !visible) {
      return;
    }
    let live = true;
    const timer = setInterval(() => {
      void client
        .query<{ smbServerSearch: SmbServerSearch }>(
          SMB_SERVER_SEARCH_QUERY,
          {},
          { requestPolicy: "network-only" },
        )
        .toPromise()
        .then((answer) => {
          if (live && answer.data) {
            setSearch(answer.data.smbServerSearch);
          }
        });
    }, 1000);
    return () => {
      live = false;
      clearInterval(timer);
    };
  }, [client, running, visible]);

  const servers = search?.servers ?? [];
  const outcome = search?.outcome ?? null;
  const waiting = failure === null && (search === null || running);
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
      {servers.map((server) => (
        <GridRow
          key={server.id}
          columns={SERVER_COLUMNS}
          testId={settingsIds.shareServer(server.id)}
          className="min-h-[40px] border-b border-wv-hairline px-4 sm:px-[22px] wv-touch:min-h-11"
          onClick={() => onChoose(server)}
        >
          <Cell>{server.name ?? "—"}</Cell>
          <Cell mono title={server.addresses.join(", ")}>
            {server.addresses.join(", ") || "—"}
          </Cell>
          <Cell className="text-wv-secondary">
            {server.domain ?? server.workgroup ?? "—"}
          </Cell>
        </GridRow>
      ))}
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
  const client = useClient();
  const [answer, setAnswer] = useState<SmbHostShares | null>(null);
  const [failure, setFailure] = useState<string | null>(null);

  const list = useEffectEvent((live: () => boolean) => {
    void client
      .mutation<{ smbHostShares: SmbHostShares }>(SMB_HOST_SHARES_MUTATION, {
        input,
      })
      .toPromise()
      .then((result) => {
        if (!live()) {
          return;
        }
        if (result.error) {
          setFailure(refusalMessage(t, result.error));
        } else {
          setAnswer(result.data?.smbHostShares ?? null);
        }
      });
  });
  useEffect(() => {
    let live = true;
    list(() => live);
    return () => {
      live = false;
    };
  }, []);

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
