// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useEffectEvent, useMemo, useState } from "react";
import { useQuery, useSubscription } from "urql";
import {
  SMB_SHARE_ROUTES_SUBSCRIPTION,
  SMB_SHARES_QUERY,
} from "@/graphql/shares";
import { useTranslate } from "@/lib/context/translate-context";
import type { ConsumerKind } from "@/lib/networking";
import { usePageVisible } from "@/lib/page-visible";
import { refusalMessage } from "@/lib/refusal";
import {
  foundAddress,
  sharePlace,
  pickedShare,
  smbAddress,
  testResultText,
  type SmbServerFound,
  type SmbShare,
} from "@/lib/smb-shares";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { SecondaryButton, TextField } from "../../../components/controls";
import { Icon } from "../../../components/icons";
import { RecordEditor } from "../../../components/RecordEditor";
import { Cell } from "../../../components/rows";
import { onTv } from "../../../components/tv-frame";
import { WorkingOverlay } from "../../../components/WorkingOverlay";
import { formatSize } from "../../../data/format";
import { settingsIds, testIds } from "../../../testids";
import {
  SettingsBlocks,
  useSettingsPanelActive,
  useSettingsSearch,
  type SettingsBlock,
} from "../framework";
import { FindServersDialog, HostSharesDialog } from "./ShareLookups";
import { useShareEditor } from "./share-operations";
import { TvServerScreen, TvShareScreen, TvSharesScreen } from "./TvShares";

interface ShareRoutes {
  networkFlow: {
    consumers: { id: number; name: string; kind: ConsumerKind }[];
  };
}

/** Which shares there are and what they are called, as one value to compare. */
const standing = (shares: readonly { id: number; name: string }[]) =>
  JSON.stringify(
    shares.map(({ id, name }) => [id, name] as const).sort(([a], [b]) => a - b),
  );

/**
 * SMB shares: the servers a category's finished jobs can be sent to. Each has
 * a route of its own, edited under Networking with the others.
 */
export function SharesPanel() {
  const t = useTranslate();
  const [{ data, error: listError, fetching }, reexecute] = useQuery<{
    smbShares: SmbShare[];
  }>({ query: SMB_SHARES_QUERY, requestPolicy: "cache-and-network" });
  const [editing, setEditing] = useState<SmbShare | "new" | null>(null);

  // The TV app has screens of its own, on the same operations. A settings
  // search still lists the shares as the table does.
  const tv = onTv();
  const active = useSettingsPanelActive();
  const searching = useSettingsSearch().trim() !== "";
  const [server, setServer] = useState<SmbServerFound | null>(null);
  const [focusShare, setFocusShare] = useState<number | null>(null);

  const shares = useMemo(
    () =>
      [...(data?.smbShares ?? [])].sort((left, right) =>
        left.name.localeCompare(right.name),
      ),
    [data?.smbShares],
  );
  const reread = () => reexecute({ requestPolicy: "network-only" });

  // A share added, renamed or removed elsewhere changes the network's routes.
  const visible = usePageVisible();
  const [routes] = useSubscription<ShareRoutes>({
    query: SMB_SHARE_ROUTES_SUBSCRIPTION,
    pause: !active || searching || !visible,
  });
  const routed = useMemo(
    () =>
      routes.data === undefined
        ? null
        : standing(
            routes.data.networkFlow.consumers.filter(
              ({ kind }) => kind === "SHARE",
            ),
          ),
    [routes.data],
  );
  const follow = useEffectEvent((now: string) => {
    if (data !== undefined && now !== standing(data.smbShares)) reread();
  });
  useEffect(() => {
    if (routed !== null) follow(routed);
  }, [routed]);
  const onOff = (on: boolean) => t(on ? "next.common.on" : "next.common.off");

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "shares",
      title: t("next.settings.panel.shares"),
      wide: true,
      columns:
        "minmax(0, 1fr) minmax(0, 1.2fr) minmax(0, 1fr) 150px 130px 100px",
      headers: [
        t("next.categories.name"),
        t("next.providers.host"),
        t("next.shares.share"),
        t("next.shares.encryption"),
        t("next.shares.verify"),
        "",
      ],
      empty: t("next.shares.empty"),
      failure: listError
        ? {
            message: refusalMessage(t, listError),
            retry: { label: t("next.networking.retry"), onClick: reread },
          }
        : undefined,
      add: {
        label: t("next.shares.add"),
        onClick: () => {
          setServer(null);
          setEditing("new");
        },
      },
      onRowClick: (id) =>
        setEditing(shares.find((share) => String(share.id) === id) ?? null),
      rows: shares.map((share) => ({
        id: String(share.id),
        searchText: `${share.name} ${smbAddress(share)} ${share.share}`,
        touch: {
          name: share.name,
          lines: [
            sharePlace(share),
            `${t("next.shares.encryption")}: ${onOff(share.requireEncryption)} · ${t("next.shares.verify")}: ${onOff(share.verifyUploads)}`,
          ],
        },
        cells: [
          <Cell key="name" title={share.name}>
            {share.name}
          </Cell>,
          <Cell key="host" mono title={smbAddress(share)}>
            {smbAddress(share)}
          </Cell>,
          <Cell key="share" mono className="text-wv-secondary">
            {share.share}
          </Cell>,
          <Cell key="encryption">{onOff(share.requireEncryption)}</Cell>,
          <Cell key="verify">{onOff(share.verifyUploads)}</Cell>,
          <span
            key="actions"
            className="ml-auto"
            onClick={(event) => event.stopPropagation()}
          >
            <SecondaryButton
              size="compact"
              icon="edit"
              onClick={() => setEditing(share)}
            >
              {t("next.common.edit")}
            </SecondaryButton>
          </span>,
        ],
      })),
    },
  ];

  if (tv) {
    return (
      <>
        {active && !searching ? (
          <TvSharesScreen
            shares={shares}
            failure={listError ? refusalMessage(t, listError) : null}
            focusShare={focusShare}
            onFocused={() => setFocusShare(null)}
            onOpenShare={setEditing}
            onOpenServer={(server) => {
              setServer(server);
              setEditing("new");
            }}
          />
        ) : (
          <SettingsBlocks blocks={blocks} loading={fetching && !data} />
        )}
        {editing === null ? null : editing === "new" ? (
          <TvServerScreen
            server={server}
            onSaved={(id) => {
              setFocusShare(id);
              setEditing(null);
              reread();
            }}
            onClose={() => setEditing(null)}
          />
        ) : (
          <TvShareScreen
            share={editing}
            onChanged={() => {
              setEditing(null);
              reread();
            }}
            onClose={() => setEditing(null)}
          />
        )}
      </>
    );
  }

  return (
    <>
      <SettingsBlocks blocks={blocks} loading={fetching && !data} />
      {editing === null ? null : (
        <ShareEditor
          saved={editing === "new" ? null : editing}
          onClose={(changed) => {
            setEditing(null);
            if (changed) {
              reread();
            }
          }}
        />
      )}
    </>
  );
}

/** One share in its editor, mounted while it is open. */
function ShareEditor({
  saved,
  onClose,
}: {
  saved: SmbShare | null;
  onClose: (changed: boolean) => void;
}) {
  const t = useTranslate();
  const {
    form,
    patch,
    error,
    addressProblem,
    busy,
    testing,
    result,
    testable,
    listing,
    removing,
    setRemoving,
    save,
    test,
    remove,
  } = useShareEditor({
    saved,
    onSaved: () => onClose(true),
    onRemoved: () => onClose(true),
  });
  const [picking, setPicking] = useState<"server" | "share" | null>(null);

  return (
    <>
      <RecordEditor
        open
        testId={testIds.dialog("share")}
        title={saved?.name ?? t("next.shares.add")}
        width={620}
        overlay={
          testing ? (
            <WorkingOverlay label={t("next.providers.testing")} />
          ) : undefined
        }
        error={error}
        errorCode={addressProblem}
        busy={busy}
        onSave={() => void save()}
        onDismiss={() => onClose(false)}
        onDelete={saved ? () => setRemoving(true) : undefined}
        deleteLabel={t("next.shares.remove")}
        extraActions={
          <SecondaryButton
            icon="test"
            testId={settingsIds.shareTest}
            disabled={!testable || testing || busy}
            onClick={() => void test()}
          >
            {t("next.providers.test")}
          </SecondaryButton>
        }
        sections={[
          {
            id: "share-connection",
            title: t("next.providers.connection"),
            fields: [
              {
                id: "shareName",
                label: t("next.categories.name"),
                control: {
                  kind: "text",
                  mono: false,
                  value: form.name,
                  onChange: (name) => patch({ name }),
                },
              },
              {
                id: "shareHost",
                label: t("next.providers.host"),
                control: {
                  kind: "custom",
                  control: (
                    <div className="flex w-full min-w-0 gap-2 wv-touch:flex-wrap">
                      <TextField
                        testId={testIds.field("shareHost")}
                        label={t("next.providers.host")}
                        value={form.address}
                        invalid={addressProblem !== null}
                        onChange={(address) => patch({ address })}
                        className="min-w-0 flex-1 wv-touch:flex-[1_1_180px]"
                      />
                      <SecondaryButton
                        icon="search"
                        testId={settingsIds.shareFindServers}
                        onClick={() => setPicking("server")}
                      >
                        {t("next.shares.findServers")}
                      </SecondaryButton>
                    </div>
                  ),
                },
              },
              {
                id: "shareUsername",
                label: t("next.providers.username"),
                control: {
                  kind: "text",
                  secret: true,
                  value: form.username,
                  onChange: (username) => patch({ username }),
                },
              },
              {
                id: "shareDomain",
                label: t("next.shares.domain"),
                control: {
                  kind: "text",
                  value: form.domain,
                  onChange: (domain) => patch({ domain }),
                },
              },
              {
                id: "sharePassword",
                label: t("next.providers.password"),
                control: {
                  kind: "text",
                  type: "password",
                  value: form.password,
                  placeholder: saved?.hasPassword ? "••••••••" : "",
                  onChange: (password) => patch({ password }),
                },
              },
              {
                id: "shareShare",
                label: t("next.shares.share"),
                control: {
                  kind: "custom",
                  control: (
                    <div className="flex w-full min-w-0 gap-2 wv-touch:flex-wrap">
                      <TextField
                        testId={testIds.field("shareShare")}
                        label={t("next.shares.share")}
                        value={form.share}
                        onChange={(share) => patch({ share })}
                        className="min-w-0 flex-1 wv-touch:flex-[1_1_180px]"
                      />
                      <SecondaryButton
                        icon="browse"
                        testId={settingsIds.shareChoose}
                        disabled={listing === null}
                        onClick={() => setPicking("share")}
                      >
                        {t("next.shares.chooseShare")}
                      </SecondaryButton>
                    </div>
                  ),
                },
              },
              {
                id: "shareRequireEncryption",
                label: t("next.shares.encryption"),
                control: {
                  kind: "toggle",
                  value: form.requireEncryption,
                  onChange: (requireEncryption) => patch({ requireEncryption }),
                },
              },
              {
                id: "shareVerifyUploads",
                label: t("next.shares.verify"),
                control: {
                  kind: "toggle",
                  value: form.verifyUploads,
                  onChange: (verifyUploads) => patch({ verifyUploads }),
                },
              },
            ],
          },
        ]}
      >
        {result ? (
          <div className="flex-none border-t border-wv-hairline px-4 py-4 sm:px-6">
            <div
              role="status"
              data-testid={settingsIds.shareTestResult}
              data-outcome={result.outcome}
              className={`flex items-center gap-3 px-[12px] py-[11px] ${
                result.outcome === "OK"
                  ? "bg-wv-ok text-wv-on-ok"
                  : "bg-wv-error text-wv-on-error"
              }`}
            >
              <Icon name="test" size={22} className="flex-none self-start" />
              <span className="flex min-w-0 flex-col gap-[5px]">
                <span className="text-[13.5px] leading-[1.35] font-semibold tracking-[-0.005em]">
                  {testResultText(t, result)}
                </span>
                {result.freeBytes === null ||
                result.totalBytes === null ? null : (
                  <span className="font-wv-mono text-[11px] leading-none">
                    {t("next.shares.room", {
                      free: formatSize(result.freeBytes),
                      total: formatSize(result.totalBytes),
                    })}
                  </span>
                )}
              </span>
            </div>
          </div>
        ) : null}
      </RecordEditor>

      {picking === "server" ? (
        <FindServersDialog
          onDismiss={() => setPicking(null)}
          onChoose={(server) => {
            patch({ address: foundAddress(server) });
            setPicking(null);
          }}
        />
      ) : null}
      {picking === "share" && listing ? (
        <HostSharesDialog
          input={listing}
          onDismiss={() => setPicking(null)}
          onChoose={(share) => {
            patch(saved ? { share } : pickedShare(share));
            setPicking(null);
          }}
        />
      ) : null}

      <ConfirmDialog
        open={removing}
        testId={testIds.dialog("share-remove")}
        title={t("next.shares.remove")}
        body={t("next.shares.removeBody", { name: saved?.name ?? "" })}
        busy={busy}
        confirmLabel={t("next.shares.remove")}
        onConfirm={() => void remove()}
        onDismiss={() => setRemoving(false)}
      />
    </>
  );
}
