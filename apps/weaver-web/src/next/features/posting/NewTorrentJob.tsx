// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useNavigate } from "react-router";
import { useClient, useMutation, useQuery } from "urql";
import { usePostingAbilities } from "./use-posting-abilities";
import {
  CREATE_TORRENT_JOB_MUTATION,
  I2P_TORRENT_AVAILABLE_QUERY,
  I2P_TORRENT_NAMES_QUERY,
  TORRENT_CREATE_PLAN_QUERY,
} from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import type { FailedRequest } from "@/lib/refusal";
import { DetailBlock, KeyValueRow } from "../../components/chrome";
import {
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../../components/controls";
import { formatCount, formatSize } from "../../data/format";
import { postingIds, testIds } from "../../testids";
import { FieldRows, type FieldSpec } from "../../pages/settings/framework";
import { DirectoryBrowserDialog } from "../DirectoryBrowserDialog";
import {
  EMPTY_TORRENT_DRAFT,
  badUrlLines,
  TORRENT_PIECE_SIZES,
  torrentDraftReady,
  torrentInput,
  type TorrentCreateFormat,
  type TorrentJobDraft,
  uploadJobPath,
} from "./data";
import { postingRefusal } from "./refusal";

interface TorrentCreatePlan {
  name: string;
  singleFile: boolean;
  format: TorrentCreateFormat;
  fileCount: number;
  totalBytes: number;
  pieceLength: number;
  pieceCount: number;
}

const FORMATS: readonly TorrentCreateFormat[] = ["HYBRID", "V1", "V2"];

/**
 * A new torrent job: the file or folder it is made from, its options, a
 * preview of its pieces, and Start. The made torrent is seeded where its
 * source lies unless Start seeding is turned off.
 */
export function NewTorrentJob() {
  const t = useTranslate();
  const navigate = useNavigate();
  const client = useClient();
  const { admin } = usePostingAbilities();
  const [{ data: availability }] = useQuery<{ i2pTorrentAvailable: boolean }>({
    query: I2P_TORRENT_AVAILABLE_QUERY,
    requestPolicy: "network-only",
  });
  const [alternate, setAlternate] = useState("");
  const [pages, setPages] = useState<string[]>([]);
  const [, createJob] = useMutation(CREATE_TORRENT_JOB_MUTATION);
  const [draft, setDraft] = useState<TorrentJobDraft>(EMPTY_TORRENT_DRAFT);
  const [plan, setPlan] = useState<TorrentCreatePlan | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [picking, setPicking] = useState<"file" | "folder" | null>(null);

  const change = (next: Partial<TorrentJobDraft>) => {
    setDraft({ ...draft, ...next });
    setPlan(null);
  };
  const failed = (failure: FailedRequest) => {
    setError(postingRefusal(t, failure));
    setBusy(false);
  };

  const preview = async () => {
    setBusy(true);
    setError(null);
    const result = await client
      .query<{ torrentCreatePlan: TorrentCreatePlan | null }>(
        TORRENT_CREATE_PLAN_QUERY,
        { input: torrentInput(draft) },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (result.error) return failed(result.error);
    setBusy(false);
    setPlan(result.data?.torrentCreatePlan ?? null);
  };

  const start = async () => {
    setBusy(true);
    setError(null);
    const result = await createJob({ input: torrentInput(draft) });
    if (result.error) return failed(result.error);
    setBusy(false);
    const id = (result.data as { createTorrentJob?: { id: number } })
      ?.createTorrentJob?.id;
    if (id !== undefined) void navigate(uploadJobPath(id));
  };

  const [{ data: page, fetching }] = useQuery<{
    i2pNames: { items: { name: string }[]; more: boolean };
  }>({
    query: I2P_TORRENT_NAMES_QUERY,
    variables: { after: pages.at(-1) ?? null },
    pause: !admin || !draft.i2pOnly,
  });
  const names =
    admin && draft.i2pOnly && !fetching ? page?.i2pNames : undefined;
  const selected =
    names && new Set(draft.trackers.split(/\r?\n/).map((line) => line.trim()));
  const badTrackers = badUrlLines(draft.trackers, draft.i2pOnly);
  const badWebSeeds = draft.i2pOnly ? [] : badUrlLines(draft.webSeeds);
  const notUrl = (lines: number[], example: string) =>
    lines.length === 0
      ? undefined
      : t("next.posting.torrent.notUrl", {
          lines: lines.join(", "),
          example,
        });
  const canPlan =
    !busy &&
    torrentDraftReady(draft) &&
    badTrackers.length === 0 &&
    (!draft.i2pOnly ||
      (!!availability?.i2pTorrentAvailable && draft.trackers.trim() !== "")) &&
    badWebSeeds.length === 0;
  const fields: FieldSpec[] = [
    {
      id: "torrent-source",
      label: t("next.posting.torrent.source"),
      stacked: true,
      control: {
        kind: "custom",
        control: (
          <div className="flex flex-col gap-2">
            <TextField
              testId={testIds.field("torrent-source-path")}
              value={draft.sourcePath}
              onChange={(sourcePath) => change({ sourcePath })}
              label={t("next.posting.torrent.source")}
              className="w-full font-wv-mono"
            />
            <span className="flex gap-2">
              <SecondaryButton
                icon="chooseFile"
                size="compact"
                onClick={() => setPicking("file")}
              >
                {t("next.posting.chooseFile")}
              </SecondaryButton>
              <SecondaryButton
                icon="browse"
                size="compact"
                onClick={() => setPicking("folder")}
              >
                {t("next.posting.chooseFolder")}
              </SecondaryButton>
            </span>
          </div>
        ),
      },
    },
    {
      id: "torrent-format",
      label: t("next.posting.torrent.format"),
      control: {
        kind: "segmented",
        value: draft.format,
        options: FORMATS.map((format) => ({
          value: format,
          label: t(`next.posting.torrentFormat.${format}`),
        })),
        onChange: (format) => change({ format: format as TorrentCreateFormat }),
      },
    },
    {
      id: "torrent-piece-size",
      label: t("next.posting.torrent.pieceSize"),
      control: {
        kind: "select",
        value: draft.pieceLength === null ? "" : String(draft.pieceLength),
        options: [
          { value: "", label: t("next.posting.pieceSizeAuto") },
          ...TORRENT_PIECE_SIZES.map((size) => ({
            value: String(size),
            label: formatSize(size),
          })),
        ],
        onChange: (next) =>
          change({ pieceLength: next === "" ? null : Number(next) }),
      },
    },
    {
      id: "torrent-private",
      label: t("next.posting.torrent.private"),
      control: {
        kind: "toggle",
        value: draft.private,
        onChange: (value) => change({ private: value }),
      },
    },
    ...(availability?.i2pTorrentAvailable || draft.i2pOnly
      ? [
          {
            id: "torrent-i2p",
            label: t("next.posting.torrent.i2p"),
            help: t("next.i2p.nameRisk"),
            control: {
              kind: "toggle",
              value: !!draft.i2pOnly,
              onChange: (i2pOnly: boolean) => {
                setAlternate(draft.trackers);
                change({ i2pOnly, trackers: alternate });
              },
            },
          } satisfies FieldSpec,
        ]
      : []),
    ...(names && (names.items.length || pages.length)
      ? [
          {
            id: "torrent-i2p-names",
            label: t("next.posting.torrent.trackers"),
            stacked: true,
            control: {
              kind: "custom",
              control: (
                <div className="flex flex-wrap gap-2">
                  {names.items.map(({ name }) => {
                    const url = "http://" + name + "/announce";
                    return (
                      <SecondaryButton
                        size="compact"
                        key={name}
                        testId={testIds.row("i2p-trackers", name)}
                        disabled={selected?.has(url)}
                        onClick={() =>
                          change({
                            trackers: [draft.trackers.trim(), url]
                              .filter(Boolean)
                              .join("\n\n"),
                          })
                        }
                      >
                        {name}
                      </SecondaryButton>
                    );
                  })}
                  {pages.length > 0 && (
                    <SecondaryButton
                      size="compact"
                      onClick={() => setPages(pages.slice(0, -1))}
                    >
                      {t("next.vpn.previousPage")}
                    </SecondaryButton>
                  )}
                  {names.more && (
                    <SecondaryButton
                      size="compact"
                      onClick={() =>
                        setPages([...pages, names.items.at(-1)!.name])
                      }
                    >
                      {t("next.vpn.nextPage")}
                    </SecondaryButton>
                  )}
                </div>
              ),
            },
          } satisfies FieldSpec,
        ]
      : []),
    {
      id: "torrent-trackers",
      label: t("next.posting.torrent.trackers"),
      stacked: true,
      control: {
        kind: "textarea",
        value: draft.trackers,
        rows: 4,
        secret: true,
        onChange: (trackers) => change({ trackers }),
      },
      under: draft.i2pOnly
        ? (notUrl(badTrackers, "http://<hash>.b32.i2p/announce") ??
          "http://<hash>.b32.i2p/announce")
        : notUrl(badTrackers, "udp://tracker.example:1337/announce"),
    },
    {
      id: "torrent-web-seeds",
      label: t("next.posting.torrent.webSeeds"),
      stacked: true,
      control: {
        kind: "textarea",
        value: draft.webSeeds,
        rows: 2,
        secret: true,
        onChange: (webSeeds) => change({ webSeeds }),
      },
      under: notUrl(badWebSeeds, "https://files.example/"),
    },
    {
      id: "torrent-comment",
      label: t("next.posting.torrent.comment"),
      control: {
        kind: "text",
        value: draft.comment,
        onChange: (comment) => change({ comment }),
      },
    },
    {
      id: "torrent-info-source",
      label: t("next.posting.torrent.infoSource"),
      control: {
        kind: "text",
        value: draft.source,
        onChange: (source) => change({ source }),
      },
    },
    {
      id: "torrent-ignore-dotfiles",
      label: t("next.posting.torrent.ignoreDotfiles"),
      control: {
        kind: "toggle",
        value: draft.ignoreDotfiles,
        onChange: (ignoreDotfiles) => change({ ignoreDotfiles }),
      },
    },
    {
      id: "torrent-start-seeding",
      label: t("next.posting.torrent.startSeeding"),
      control: {
        kind: "toggle",
        value: draft.startSeeding,
        onChange: (startSeeding) => change({ startSeeding }),
      },
    },
  ];

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      <DetailBlock title={t("next.posting.newTorrent")}>
        <FieldRows
          fields={
            draft.i2pOnly
              ? fields.filter((f) => f.id !== "torrent-web-seeds")
              : fields
          }
        />
      </DetailBlock>
      {plan ? (
        <DetailBlock title={t("next.posting.plan")}>
          <KeyValueRow label={t("next.posting.name")} value={plan.name} />
          <KeyValueRow
            label={t("next.posting.planFiles")}
            value={formatCount(plan.fileCount)}
          />
          <KeyValueRow
            label={t("next.posting.planPayload")}
            value={formatSize(plan.totalBytes)}
          />
          <KeyValueRow
            label={t("next.posting.torrent.format")}
            value={t(`next.posting.torrentFormat.${plan.format}`)}
          />
          <KeyValueRow
            label={t("next.posting.torrent.pieceSize")}
            value={formatSize(plan.pieceLength)}
          />
          <KeyValueRow
            label={t("next.posting.torrent.pieces")}
            value={formatCount(plan.pieceCount)}
          />
        </DetailBlock>
      ) : null}
      {error ? (
        <p
          role="alert"
          className="border-b border-wv-hairline px-4 py-3 text-[12.5px] text-wv-error-text sm:px-[22px]"
        >
          {error}
        </p>
      ) : null}
      <div className="flex flex-wrap justify-end gap-2 px-4 py-4 sm:px-[22px]">
        <SecondaryButton
          testId={postingIds.preview}
          icon="inspectFile"
          disabled={!canPlan}
          onClick={() => void preview()}
        >
          {t("next.posting.preview")}
        </SecondaryButton>
        <PrimaryButton
          testId={postingIds.start}
          icon="go"
          disabled={!canPlan}
          onClick={() => void start()}
        >
          {t("next.posting.start")}
        </PrimaryButton>
      </div>

      <DirectoryBrowserDialog
        open={picking !== null}
        initialPath={draft.sourcePath.trim() || null}
        pick={picking === "file" ? "file" : "folder"}
        title={
          picking === "file"
            ? t("next.posting.chooseFile")
            : t("next.posting.chooseFolder")
        }
        onClose={() => setPicking(null)}
        onChoose={(sourcePath) => {
          setPicking(null);
          change({ sourcePath });
        }}
      />
    </div>
  );
}
