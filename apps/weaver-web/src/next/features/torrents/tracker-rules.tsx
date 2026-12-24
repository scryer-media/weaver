// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useMutation } from "urql";
import { SAVE_TRACKER_RULE_MUTATION } from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  announceHosts,
  domainPattern,
  patternParts,
  torrentTrackers,
  trackerHost,
  typedPattern,
} from "@/lib/tracker-hosts";
import { cn } from "@/lib/utils";
import {
  CheckBox,
  SecondaryButton,
  Segmented,
  Select,
  TextField,
} from "../../components/controls";
import { onTv } from "../../components/tv-frame";
import { EM_DASH } from "../../data/format";
import {
  INHERIT,
  leafInput,
  seedingFrom,
  seedingInherits,
  seedingInput,
  type Leaf,
  type SeedingPolicy,
} from "../../pages/settings/seeding";

/** What the torrent settings and the first-run setup edit and save a tracker rule with. */

export type TorrentClient = "WEAVER" | "QBITTORRENT";

export type TorrentEncryption =
  "ALLOWED" | "PREFERRED" | "REQUIRE" | "DISABLED";
export type PeerTransport = "TCP" | "UTP";

export interface TrackerRuleForm {
  name: string;
  hostPatterns: string[];
  seeding: SeedingPolicy;
  neverPause: boolean;
  unpack: boolean | null;
  client: TorrentClient | null;
  torrentRoute: boolean;
  dht: boolean | null;
  pex: boolean | null;
  lsd: boolean | null;
  webrtc: boolean | null;
  encryption: TorrentEncryption | null;
  peerTcp: boolean | null;
  peerUtp: boolean | null;
  preferDownloading: PeerTransport | null;
  preferSeeding: PeerTransport | null;
  uploadCap: Leaf<number>;
  forced: boolean;
  /** A certificate and key pasted to replace the rule's; both blank keeps it. */
  certificatePem: string;
  privateKeyPem: string;
  /** The rule's certificate is to be cleared. */
  sslCleared: boolean;
  /** The rule's archive passwords are to be cleared. */
  passwordsCleared: boolean;
}

export const NEW_TRACKER_RULE: TrackerRuleForm = {
  name: "",
  hostPatterns: [],
  seeding: seedingFrom(null),
  neverPause: false,
  unpack: null,
  client: null,
  torrentRoute: false,
  dht: null,
  pex: null,
  lsd: null,
  webrtc: null,
  encryption: null,
  peerTcp: null,
  peerUtp: null,
  preferDownloading: null,
  preferSeeding: null,
  uploadCap: INHERIT,
  forced: false,
  certificatePem: "",
  privateKeyPem: "",
  sslCleared: false,
  passwordsCleared: false,
};

/** The rule's peer sources beside its trackers, each switched on its own. */
export const DISCOVERY_SWITCHES = [
  {
    key: "dht",
    label: "next.torrents.trackerRuleDht",
    keywords: "dht peer discovery private",
  },
  {
    key: "pex",
    label: "next.torrents.trackerRulePex",
    keywords: "pex peer exchange private",
  },
  {
    key: "lsd",
    label: "next.torrents.trackerRuleLsd",
    keywords: "lsd local peer discovery private",
  },
] as const;

/** The certificate a rule's save sends: pasted, cleared, or left out to keep the rule's. */
function sslInput(form: TrackerRuleForm) {
  if (form.certificatePem.trim() !== "" || form.privateKeyPem.trim() !== "") {
    return {
      ssl: {
        certificatePem: form.certificatePem,
        privateKeyPem: form.privateKeyPem,
      },
    };
  }
  return form.sslCleared ? { ssl: null } : {};
}

/** A rule as its save sends it; terms that all inherit are sent as none. */
function trackerRuleInput(form: TrackerRuleForm) {
  return {
    name: form.name.trim(),
    hostPatterns: form.hostPatterns,
    seeding: seedingInherits(form.seeding) ? null : seedingInput(form.seeding),
    neverPause: form.neverPause,
    unpack: form.unpack,
    client: form.client,
    torrentRoute: form.torrentRoute,
    dht: form.dht,
    pex: form.pex,
    lsd: form.lsd,
    webrtc: form.webrtc,
    encryption: form.encryption,
    peerTcp: form.peerTcp,
    peerUtp: form.peerUtp,
    preferDownloading: form.preferDownloading,
    preferSeeding: form.preferSeeding,
    uploadCap: leafInput(form.uploadCap),
    forced: form.forced,
    ...sslInput(form),
    clearArchivePasswords: form.passwordsCleared,
  };
}

/** The form on other hosts; a new rule is named after its first host until a name is typed. */
export function withHosts(
  form: TrackerRuleForm,
  hostPatterns: string[],
): TrackerRuleForm {
  return {
    ...form,
    hostPatterns,
    name:
      form.name.trim() === "" && hostPatterns[0]
        ? patternParts(hostPatterns[0]).host
        : form.name,
  };
}

/** A rule as a save sends every rule back; the queries name the rest of its fields. */
export interface SavedTrackerRule {
  id: number;
  name: string;
  hostPatterns: string[];
}

type SaveTrackerRuleResult =
  | { kind: "saved"; rules: SavedTrackerRule[] }
  | { kind: "refused"; message: string };

/** Saves a rule, a new one under no id, and hears every rule as it is then. */
export function useSaveTrackerRule(): (
  id: number | null,
  form: TrackerRuleForm,
) => Promise<SaveTrackerRuleResult> {
  const t = useTranslate();
  const [, saveRule] = useMutation<{ saveTrackerRule: SavedTrackerRule[] }>(
    SAVE_TRACKER_RULE_MUTATION,
  );
  return async (id, form) => {
    const { data, error } = await saveRule({
      id,
      input: trackerRuleInput(form),
    });
    return error || !data
      ? {
          kind: "refused",
          message:
            error?.graphQLErrors[0]?.message ??
            error?.message ??
            t("next.torrents.saveFailed"),
        }
      : { kind: "saved", rules: data.saveTrackerRule };
  };
}

type HostSource = "known" | "custom" | "file";

/**
 * A rule's hosts, each a row to tick: ones a torrent has announced to, typed,
 * or the trackers a .torrent file names, read in the browser. A typed domain
 * covers every host under it. A file replaces the list with its trackers: a
 * private one ticks every tracker it names, a public one its main tracker
 * only. The hosts a bound tracker file covers stay ticked.
 */
export function HostPicker({
  t,
  value,
  onChange,
  known,
  locked,
  lockedBy,
  helperLines,
}: {
  t: Translate;
  value: readonly string[];
  onChange: (patterns: string[]) => void;
  known: readonly string[];
  locked: readonly string[];
  lockedBy: string | null;
  /** Whether the sentences that explain the list and a chosen file are shown. */
  helperLines: boolean;
}) {
  const [source, setSource] = useState<HostSource>(
    known.length > 0 ? "known" : "custom",
  );
  // Rows offered but not ticked, kept so a host unticked can be ticked again.
  const [offered, setOffered] = useState<string[]>([]);
  const [typed, setTyped] = useState("");
  const [file, setFile] = useState<{ name: string; private: boolean } | null>(
    null,
  );
  const [fileError, setFileError] = useState<string | null>(null);
  const [dragging, setDragging] = useState(false);
  const fileRef = useRef<HTMLInputElement>(null);
  const rows = [...new Set([...value, ...offered])];

  const tick = (pattern: string, on: boolean) => {
    onChange(
      on
        ? [...new Set([...value, pattern])]
        : value.filter((kept) => kept !== pattern),
    );
  };
  const add = (patterns: readonly string[], ticked: readonly string[]) => {
    setOffered((current) => [...new Set([...current, ...patterns])]);
    onChange([...new Set([...value, ...ticked])]);
  };

  const read = async (picked: File) => {
    const trackers = torrentTrackers(
      new Uint8Array(await picked.arrayBuffer()),
    );
    const mainHost = trackers?.main ? trackerHost(trackers.main) : null;
    const main = mainHost ? domainPattern(mainHost) : null;
    const patterns = trackers
      ? [
          ...new Set([
            ...(main ? [main] : []),
            ...announceHosts(trackers.all).map(domainPattern),
          ]),
        ]
      : [];
    setFileError(
      trackers === null
        ? t("next.torrents.trackerRuleFileInvalid")
        : patterns.length === 0
          ? t("next.torrents.trackerRuleFileEmpty")
          : null,
    );
    setFile(trackers ? { name: picked.name, private: trackers.private } : null);
    // A file chosen replaces the list with its trackers, so a second file
    // never adds to the first; the hosts a bound tracker file locks stay.
    setOffered(patterns);
    onChange([
      ...new Set([
        ...locked,
        ...(trackers?.private ? patterns : main ? [main] : []),
      ]),
    ]);
  };

  const customRef = useRef<HTMLDivElement>(null);
  const addTyped = () => {
    const pattern = typedPattern(typed);
    if (pattern !== "") {
      add([pattern], [pattern]);
      setTyped("");
    }
  };

  const label = t("next.torrents.trackerRuleHosts");
  return (
    // A .torrent dropped anywhere on the picker is read as a chosen one is.
    <div
      className={cn(
        "flex min-w-0 flex-col gap-2",
        dragging && "outline-1 outline-offset-4 outline-wv-accent",
      )}
      onDragOver={(event) => {
        event.preventDefault();
        setDragging(true);
      }}
      onDragLeave={(event) => {
        // Crossing from one of its own parts to another is not leaving it.
        if (!event.currentTarget.contains(event.relatedTarget as Node | null)) {
          setDragging(false);
        }
      }}
      onDrop={(event) => {
        event.preventDefault();
        setDragging(false);
        const dropped = event.dataTransfer.files[0];
        if (dropped) {
          setSource("file");
          void read(dropped);
        }
      }}
    >
      {rows.length > 0 ? (
        <div
          className="flex min-w-0 flex-col border border-wv-control"
          data-testid="tracker-rule-hosts"
        >
          {rows.map((pattern) => {
            const { host, under } = patternParts(pattern);
            const fixed = locked.includes(pattern);
            const ticked = value.includes(pattern);
            return (
              <div
                key={pattern}
                data-testid={`tracker-rule-host-${pattern}`}
                onClick={() => (fixed ? undefined : tick(pattern, !ticked))}
                className={cn(
                  "flex min-w-0 items-center gap-3 border-b border-wv-hairline px-3 py-[7px] last:border-b-0",
                  fixed
                    ? "cursor-default"
                    : "cursor-pointer hover:bg-wv-cell-hover",
                )}
              >
                <CheckBox
                  checked={ticked}
                  disabled={fixed}
                  label={host}
                  onChange={(on) => tick(pattern, on)}
                />
                <span className="min-w-0 truncate font-wv-mono text-[12px] text-wv-fg">
                  {host}
                </span>
                <span className="min-w-0 truncate text-[12px] text-wv-muted">
                  {fixed && lockedBy
                    ? t("next.torrents.trackerRuleHostLocked", {
                        name: lockedBy,
                      })
                    : t(
                        under
                          ? "next.torrents.trackerRuleHostUnder"
                          : "next.torrents.trackerRuleHostOnly",
                      )}
                </span>
              </div>
            );
          })}
        </div>
      ) : null}
      <Segmented<HostSource>
        value={source}
        label={label}
        onChange={setSource}
        className="self-start"
        options={[
          {
            value: "known",
            label: t("next.torrents.trackerRuleHostKnown"),
            disabled: known.length === 0,
          },
          { value: "custom", label: t("next.torrents.trackerRuleHostCustom") },
          ...(onTv()
            ? []
            : [
                {
                  value: "file" as const,
                  label: t("next.torrents.trackerRuleHostFile"),
                },
              ]),
        ]}
      />
      {source === "known" ? (
        <Select
          value=""
          label={label}
          placeholder={t("next.torrents.trackerRuleHostChoose")}
          onChange={(pattern) => add([pattern], [pattern])}
          className="font-wv-mono text-[12px]"
          menuClassName="max-h-[320px]"
          options={known
            .filter((pattern) => !value.includes(pattern))
            .map((pattern) => ({ value: pattern, label: pattern }))}
        />
      ) : source === "custom" ? (
        <div ref={customRef} className="flex min-w-0 items-center gap-2">
          <TextField
            value={typed}
            label={label}
            placeholder="tracker.example"
            onChange={setTyped}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                event.preventDefault();
                addTyped();
              }
            }}
            className="min-w-0 flex-1"
          />
          <SecondaryButton
            onClick={() => {
              addTyped();
              // The button has nothing more to add; the next host goes in the field.
              if (onTv()) customRef.current?.querySelector("input")?.focus();
            }}
            disabled={typedPattern(typed) === ""}
          >
            {t("next.torrents.trackerRuleHostAdd")}
          </SecondaryButton>
        </div>
      ) : (
        <>
          <div className="flex h-[34px] min-w-0 items-center gap-3">
            <input
              ref={fileRef}
              type="file"
              accept=".torrent,application/x-bittorrent"
              aria-label={t("next.torrents.trackerRuleHostFile")}
              className="hidden"
              onChange={(event) => {
                const picked = event.target.files?.[0] ?? null;
                // Cleared so the same file can be chosen again.
                event.target.value = "";
                if (picked) {
                  void read(picked);
                }
              }}
            />
            <SecondaryButton
              icon="chooseFile"
              onClick={() => fileRef.current?.click()}
            >
              {t("next.torrents.trackerRuleChooseFile")}
            </SecondaryButton>
            {file ? (
              <span
                className="min-w-0 truncate font-wv-mono text-[12px] text-wv-fg"
                title={file.name}
              >
                {file.name}
              </span>
            ) : null}
          </div>
          {fileError ? (
            <span className="text-[12px] text-wv-error-text">{fileError}</span>
          ) : null}
          {helperLines && file && !fileError ? (
            <span className="text-[12px] leading-[1.45] text-pretty text-wv-muted">
              {t(
                file.private
                  ? "next.torrents.trackerRuleFilePrivate"
                  : "next.torrents.trackerRuleFilePublic",
              )}
            </span>
          ) : null}
        </>
      )}
      {helperLines ? (
        <span className="text-[12px] leading-[1.45] text-pretty text-wv-muted">
          {t(
            value.length === 0
              ? "next.torrents.trackerRuleHostsNone"
              : "next.torrents.trackerRuleCovers",
          )}
        </span>
      ) : null}
    </div>
  );
}

/** A rule's hosts as its row shows them: the first, and how many more. */
export function hostsSummary(
  t: Translate,
  patterns: readonly string[],
): string {
  const first = patterns[0] ? patternParts(patterns[0]).host : EM_DASH;
  return patterns.length > 1
    ? t("next.torrents.trackerRuleHostsMore", {
        host: first,
        count: patterns.length - 1,
      })
    : first;
}
