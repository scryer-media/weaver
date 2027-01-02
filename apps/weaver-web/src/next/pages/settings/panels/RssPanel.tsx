// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Fragment, useMemo, useState, type ReactNode } from "react";
import { useMutation, useQuery } from "urql";
import {
  ADD_RSS_FEED_MUTATION,
  ADD_RSS_RULE_MUTATION,
  CLEAR_RSS_SEEN_ITEMS_MUTATION,
  DELETE_RSS_FEED_MUTATION,
  DELETE_RSS_RULE_MUTATION,
  DELETE_RSS_SEEN_ITEM_MUTATION,
  RSS_SETTINGS_QUERY,
  RUN_RSS_SYNC_MUTATION,
  UPDATE_RSS_FEED_MUTATION,
  UPDATE_RSS_RULE_MUTATION,
} from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { type RoutingPolicy, type RoutingStatus } from "@/lib/proxies";
import { refusalMessage } from "@/lib/refusal";
import { settingsIds, testIds } from "@/next/testids";
import { Square } from "../../../components/chrome";
import { RecordStatus, TouchFact } from "../../../components/cards";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  RecordEditor,
  type EditorSection,
} from "../../../components/RecordEditor";
import { SecondaryButton, Select } from "../../../components/controls";
import { Icon } from "../../../components/icons";
import { RoutingState } from "../../../components/RoutingState";
import { Cell } from "../../../components/rows";
import { useCrossSeedingOn } from "../../../data/use-cross-seeding";
import { useScriptsOffered } from "../../../data/use-scripts-offered";
import { useTorrentsShown } from "../../../data/use-torrents-shown";
import { formatDate, formatSize } from "../../../data/format";
import { WV } from "../../../data/palette";
import { readScriptKind } from "../../../data/script-instances";
import type { SecretRef } from "../../../data/secrets";
import {
  usePasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import { defaultRoute } from "../../../features/networking/data";
import { LoadedRouteEditor } from "../../../features/networking/LoadedRouteEditor";
import {
  feedFailureText,
  type RssFeedFault,
} from "../../../features/rss/fault";
import {
  feedForm as formOf,
  feedInput,
  metadataText,
  NEW_FEED,
  newFeedInput,
  NO_CATEGORY,
  parseMetadata,
  type FeedForm,
  type MetadataEntry,
} from "../../../features/rss/form";
import {
  feedFieldRefusal,
  type FeedFieldRefusal,
} from "../../../features/rss/refusal";
import { secretTextProblem } from "../../../features/secrets/refusal";
import {
  typedChoice,
  type SecretChoice,
} from "../../../features/secrets/choice";
import {
  PasswordInput,
  SecretField,
} from "../../../features/secrets/SecretField";
import { SecretTextInput } from "../../../features/secrets/SecretInserts";
import { useSecretChoices } from "../../../features/secrets/useSecretChoices";
import { aroundSlot, countLabel, knownLabel } from "../../../i18n/labels";
import {
  choiceControl,
  PanelControls,
  SettingsBlocks,
  usePanelStatus,
  type FieldSpec,
  type SettingsBlock,
} from "../framework";

/**
 * RSS: the feeds weaver polls, the rules that decide what it takes from them,
 * and what it has already seen.
 *
 * Three tables rather than nested cards: a rule belongs to
 * a feed, but it reads as one flat list of decisions, and the feed it belongs
 * to is just its first column.
 */

type RuleAction = "ACCEPT" | "REJECT" | "MATCH";

interface RssRule {
  id: number;
  feedId: number;
  sortOrder: number;
  enabled: boolean;
  action: RuleAction;
  titleRegex: string | null;
  itemCategories: string[];
  minSizeBytes: number | null;
  maxSizeBytes: number | null;
  categoryOverride: string | null;
  metadata: MetadataEntry[];
}

interface RssFeed {
  /** The feed instances that run on this feed, in the order they run. */
  scriptInstanceIds: string[];
  routing: RoutingPolicy | null;
  routingStatus?: RoutingStatus;
  id: number;
  name: string;
  url: string;
  enabled: boolean;
  pollIntervalSecs: number;
  username: string | null;
  hasPassword: boolean;
  /** The secret that is the password; null for a typed one, and for none. */
  passwordSecret: SecretRef | null;
  defaultCategory: string | null;
  defaultMetadata: MetadataEntry[];
  lastPolledAt: number | null;
  lastSuccessAt: number | null;
  lastFault: RssFeedFault | null;
  consecutiveFailures: number;
  rules: RssRule[];
}

interface SeenItem {
  feedId: number;
  itemId: string;
  itemTitle: string;
  publishedAt: number | null;
  sizeBytes: number | null;
  decision: RssDecision;
  seenAt: number;
  jobId: number | null;
  itemUrl: string | null;
  error: string | null;
}

interface SyncReport {
  feedsPolled: number;
  itemsFetched: number;
  itemsNew: number;
  itemsAccepted: number;
  itemsSubmitted: number;
  itemsIgnored: number;
  errors: string[];
}

interface RssData {
  rssFeeds: RssFeed[];
  rssSeenItems: SeenItem[];
  categories: { id: number; name: string }[];
  /** Every script instance; a feed can only run one whose trigger is the feed. */
  scriptInstances?: {
    id: string;
    name: string;
    script: string;
    trigger: string;
    enabled: boolean;
  }[];
}

interface RuleForm {
  feedId: number;
  enabled: boolean;
  sortOrder: number;
  action: RuleAction;
  titleRegex: string;
  itemCategories: string;
  minSizeBytes: string;
  maxSizeBytes: string;
  categoryOverride: string;
  metadata: string;
}

const NEW_RULE: Omit<RuleForm, "feedId"> = {
  enabled: true,
  sortOrder: 0,
  action: "ACCEPT",
  titleRegex: "",
  itemCategories: "",
  minSizeBytes: "",
  maxSizeBytes: "",
  categoryOverride: NO_CATEGORY,
  metadata: "",
};

/** Labels are translation keys, resolved when the panel renders. */
const ACTION_LABELS: Record<RuleAction, string> = {
  ACCEPT: "next.rss.accept",
  REJECT: "next.rss.reject",
  MATCH: "next.rss.match",
};

const ACTIONS: readonly RuleAction[] = ["ACCEPT", "REJECT", "MATCH"];

type RssDecision =
  | "SUBMITTED"
  | "ACCEPTED"
  | "REJECTED"
  | "IGNORED"
  | "ERROR"
  | "WAITING"
  | "UNKNOWN";
const DECISION_LABELS: Record<Exclude<RssDecision, "UNKNOWN">, string> = {
  SUBMITTED: "next.rss.decision.submitted",
  ACCEPTED: "next.rss.decision.accepted",
  REJECTED: "next.rss.decision.rejected",
  IGNORED: "next.rss.decision.ignored",
  ERROR: "next.rss.decision.error",
  WAITING: "next.rss.decision.waiting",
};

function splitCommaList(value: string): string[] {
  return value
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
}

function parseBytes(value: string): number | null {
  const trimmed = value.trim();
  if (!trimmed) {
    return null;
  }
  const parsed = Number(trimmed);
  return Number.isFinite(parsed) ? parsed : null;
}

/** What the bytes come to, once some are typed. */
function sizeHelp(t: Translate, value: string): string | undefined {
  const bytes = parseBytes(value);
  return bytes === null || bytes <= 0
    ? undefined
    : t("next.rss.sizeHelpValue", { size: formatSize(bytes) });
}

function pollHelp(t: Translate, seconds: number): string {
  if (seconds % 3600 === 0) {
    return countLabel(t, "next.rss.everyHours", seconds / 3600);
  }
  if (seconds % 60 === 0) {
    return countLabel(t, "next.rss.everyMinutes", seconds / 60);
  }
  return countLabel(t, "next.rss.everySeconds", seconds);
}

function decisionLabel(t: Translate, decision: RssDecision): string {
  return knownLabel(t, DECISION_LABELS, decision);
}

function feedState(
  t: Translate,
  feed: RssFeed,
): { color: string; text: string; fault?: RssFeedFault } {
  if (!feed.enabled) {
    return { color: WV.inert, text: t("next.rss.paused") };
  }
  const failure = feedFailureText(t, feed);
  if (failure !== null) {
    return {
      color: feed.consecutiveFailures > 2 ? WV.error : WV.warn,
      text: failure,
      fault: feed.lastFault ?? undefined,
    };
  }
  return {
    color: WV.accent,
    text: feed.lastSuccessAt
      ? formatDate(feed.lastSuccessAt)
      : t("next.rss.notPolled"),
  };
}

/** One count of a report line, the number set in its own element inside the phrase. */
function reportCount(
  t: Translate,
  key: string,
  count: number,
  id: Parameters<typeof settingsIds.rssReportCount>[0],
): ReactNode {
  const [before, after] = aroundSlot(
    t,
    `${key}.${count === 1 ? "one" : "other"}`,
    "count",
  );
  return (
    <>
      {before}
      <span data-testid={settingsIds.rssReportCount(id)}>{count}</span>
      {after}
    </>
  );
}

function reportLine(t: Translate, report: SyncReport): ReactNode {
  const parts = [
    reportCount(t, "next.rss.feedsPolled", report.feedsPolled, "polled"),
    reportCount(t, "next.rss.itemsNew", report.itemsNew, "new"),
    reportCount(t, "next.rss.itemsQueued", report.itemsSubmitted, "queued"),
  ];
  if (report.itemsIgnored > 0) {
    parts.push(
      reportCount(t, "next.rss.itemsIgnored", report.itemsIgnored, "ignored"),
    );
  }
  const firstError = report.errors[0];
  if (firstError) {
    parts.push(
      <span data-testid={settingsIds.rssReportError}>{firstError}</span>,
    );
  }
  return parts.map((part, index) => (
    <Fragment key={index}>
      {index > 0 ? " · " : null}
      {part}
    </Fragment>
  ));
}

export function RssPanel() {
  const t = useTranslate();
  const torrents = useTorrentsShown();
  const scripts = useScriptsOffered();
  const crossSeeds = useCrossSeedingOn();
  const [{ data, fetching }, reexecute] = useQuery<RssData>({
    query: RSS_SETTINGS_QUERY,
  });
  const [, addFeed] = useMutation(ADD_RSS_FEED_MUTATION);
  const [, updateFeed] = useMutation(UPDATE_RSS_FEED_MUTATION);
  const [, deleteFeed] = useMutation(DELETE_RSS_FEED_MUTATION);
  const [, addRule] = useMutation(ADD_RSS_RULE_MUTATION);
  const [, updateRule] = useMutation(UPDATE_RSS_RULE_MUTATION);
  const [, deleteRule] = useMutation(DELETE_RSS_RULE_MUTATION);
  const [, forgetSeenItem] = useMutation(DELETE_RSS_SEEN_ITEM_MUTATION);
  const [, clearSeenItems] = useMutation(CLEAR_RSS_SEEN_ITEMS_MUTATION);
  const [, runSync] = useMutation(RUN_RSS_SYNC_MUTATION);

  const [feedId, setFeedId] = useState<number | "new" | null>(null);
  const [feedForm, setFeedForm] = useState<FeedForm>(NEW_FEED);
  // The field of the feed that kept it from being saved, and why.
  const [feedRefusal, setFeedRefusal] = useState<FeedFieldRefusal | null>(null);
  const secrets = useSecretChoices(feedId === null);
  const passwordCheck = usePasswordCheck();
  const [ruleId, setRuleId] = useState<number | "new" | null>(null);
  const [ruleForm, setRuleForm] = useState<RuleForm>({
    ...NEW_RULE,
    feedId: 0,
  });
  const [error, setError] = useState<string | null>(null);
  const [status, setStatus] = useState<ReactNode>(null);
  const [busy, setBusy] = useState(false);
  const [confirmFeed, setConfirmFeed] = useState<RssFeed | null>(null);
  const [confirmRule, setConfirmRule] = useState<RssRule | null>(null);
  const [confirmSeen, setConfirmSeen] = useState<SeenItem | "all" | null>(null);

  const feeds = useMemo(
    () =>
      [...(data?.rssFeeds ?? [])].sort((left, right) =>
        left.name.localeCompare(right.name),
      ),
    [data?.rssFeeds],
  );
  const categories = useMemo(
    () =>
      [...(data?.categories ?? [])].sort((left, right) =>
        left.name.localeCompare(right.name),
      ),
    [data?.categories],
  );
  const rules = useMemo(
    () =>
      feeds
        .flatMap((feed) => feed.rules.map((rule) => ({ rule, feed })))
        .sort(
          (left, right) =>
            left.feed.name.localeCompare(right.feed.name) ||
            left.rule.sortOrder - right.rule.sortOrder,
        ),
    [feeds],
  );
  const seenItems = data?.rssSeenItems ?? [];
  const feedNames = useMemo(
    () => new Map(feeds.map((feed) => [feed.id, feed.name])),
    [feeds],
  );

  usePanelStatus(error ?? status, error !== null);

  const categoryOptions = [
    { value: NO_CATEGORY, label: t("next.rss.noCategory") },
    ...categories.map((category) => ({
      value: category.name,
      label: category.name,
    })),
  ];
  const feedOptions = feeds.map((feed) => ({
    value: String(feed.id),
    label: feed.name,
  }));

  const editingFeed =
    typeof feedId === "number"
      ? (feeds.find((f) => f.id === feedId) ?? null)
      : null;
  const editingRule =
    typeof ruleId === "number"
      ? (rules.find((entry) => entry.rule.id === ruleId)?.rule ?? null)
      : null;

  const patchFeed = (next: Partial<FeedForm>) =>
    setFeedForm((current) => ({ ...current, ...next }));
  const clearFeedRefusal = (field: FeedFieldRefusal["field"]) =>
    setFeedRefusal((current) => (current?.field === field ? null : current));
  const feedProblem = (field: FeedFieldRefusal["field"]) =>
    feedRefusal?.field === field
      ? secretTextProblem(t, feedRefusal.refusal)
      : null;
  const patchRule = (next: Partial<RuleForm>) =>
    setRuleForm((current) => ({ ...current, ...next }));

  const openFeed = (feed: RssFeed | null) => {
    setError(null);
    setStatus(null);
    setFeedRefusal(null);
    setFeedForm(feed ? formOf(feed) : NEW_FEED);
    setFeedId(feed ? feed.id : "new");
  };

  const openRule = (rule: RssRule | null) => {
    setError(null);
    setStatus(null);
    setRuleForm(
      rule
        ? {
            feedId: rule.feedId,
            enabled: rule.enabled,
            sortOrder: rule.sortOrder,
            action: rule.action,
            titleRegex: rule.titleRegex ?? "",
            itemCategories: rule.itemCategories.join(", "),
            minSizeBytes:
              rule.minSizeBytes == null ? "" : String(rule.minSizeBytes),
            maxSizeBytes:
              rule.maxSizeBytes == null ? "" : String(rule.maxSizeBytes),
            categoryOverride: rule.categoryOverride ?? NO_CATEGORY,
            metadata: metadataText(rule.metadata),
          }
        : {
            ...NEW_RULE,
            feedId: feeds[0]?.id ?? 0,
            sortOrder:
              rules.length === 0
                ? 0
                : Math.max(...rules.map((e) => e.rule.sortOrder)) + 1,
          },
    );
    setRuleId(rule ? rule.id : "new");
  };

  const refresh = () => reexecute({ requestPolicy: "network-only" });

  const saveFeed = async (): Promise<CheckedOutcome> => {
    if (!feedForm.name.trim()) {
      setError(t("next.rss.nameRequired"));
      return "done";
    }
    if (!feedForm.url.trim()) {
      setError(t("next.rss.urlRequired"));
      return "done";
    }
    setBusy(true);
    setError(null);
    setFeedRefusal(null);
    const result =
      feedId === "new"
        ? await addFeed({ input: newFeedInput(feedForm) })
        : await updateFeed({ id: feedId, input: feedInput(feedForm) });
    setBusy(false);
    if (passwordCheck.needed(result.error)) {
      return "password";
    }
    if (result.error) {
      const refusal = feedFieldRefusal(result.error);
      if (refusal === null) {
        setError(refusalMessage(t, result.error));
      } else {
        setFeedRefusal(refusal);
      }
      return "done";
    }
    setFeedId(null);
    refresh();
    return "done";
  };

  const saveRule = async () => {
    if (!ruleForm.feedId) {
      setError(t("next.rss.feedRequired"));
      return;
    }
    const input = {
      enabled: ruleForm.enabled,
      sortOrder: ruleForm.sortOrder,
      action: ruleForm.action,
      titleRegex: ruleForm.titleRegex,
      itemCategories: splitCommaList(ruleForm.itemCategories),
      minSizeBytes: parseBytes(ruleForm.minSizeBytes),
      maxSizeBytes: parseBytes(ruleForm.maxSizeBytes),
      categoryOverride: ruleForm.categoryOverride,
      metadata: parseMetadata(ruleForm.metadata),
    };
    setBusy(true);
    const result =
      ruleId === "new"
        ? await addRule({ feedId: ruleForm.feedId, input })
        : await updateRule({ id: ruleId, input });
    setBusy(false);
    if (result.error) {
      setError(refusalMessage(t, result.error));
      return;
    }
    setError(null);
    setRuleId(null);
    refresh();
  };

  const sync = async (feed?: RssFeed) => {
    setError(null);
    setStatus(
      feed
        ? t("next.rss.polling", { name: feed.name })
        : t("next.rss.pollingAll"),
    );
    const result = await runSync({ feedId: feed ? feed.id : null });
    if (result.error) {
      setStatus(null);
      setError(refusalMessage(t, result.error));
      return;
    }
    const report = result.data?.runRssSync as SyncReport | undefined;
    setStatus(report ? reportLine(t, report) : t("next.rss.syncFinished"));
    refresh();
  };

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "feeds",
      title: t("next.rss.feeds"),
      columns: "minmax(0, 1fr) minmax(0, 1.3fr) 110px minmax(0, 1fr) 64px",
      headers: [
        t("next.rss.name"),
        t("next.rss.url"),
        t("next.rss.interval"),
        t("next.rss.lastPoll"),
        "",
      ],
      empty: t("next.rss.feedsEmpty"),
      touchCards: true,
      add: { label: t("next.rss.addFeed"), onClick: () => openFeed(null) },
      onRowClick: (id) => {
        const feed = feeds.find((entry) => String(entry.id) === id);
        if (feed) {
          openFeed(feed);
        }
      },
      rows: feeds.map((feed) => {
        const state = feedState(t, feed);
        return {
          id: String(feed.id),
          searchText: `${feed.name} ${feed.url} ${feed.defaultCategory ?? ""}`,
          touch: {
            name: feed.name,
            status: (
              <RecordStatus color={state.color}>
                <span
                  data-testid={settingsIds.rssFeedState}
                  data-fault={state.fault}
                >
                  {state.text}
                </span>
              </RecordStatus>
            ),
            lines: [
              <TouchFact
                key="interval"
                label={t("next.rss.interval")}
                value={`${feed.pollIntervalSecs}s`}
              />,
              <span key="url" className="block truncate">
                {feed.url}
              </span>,
            ],
            actions: (
              <SecondaryButton
                icon="refresh"
                onClick={() => void sync(feed)}
                testId={settingsIds.rssFeedPoll}
              >
                {t("next.rss.poll")}
              </SecondaryButton>
            ),
          },
          cells: [
            <span key="name" className="flex min-w-0 items-center gap-[10px]">
              <Square color={state.color} />
              <span className="min-w-0 truncate">{feed.name}</span>
            </span>,
            <Cell key="url" mono className="text-wv-muted" title={feed.url}>
              {feed.url}
            </Cell>,
            <Cell key="interval" mono className="text-wv-secondary">
              {feed.pollIntervalSecs}s
            </Cell>,
            <Cell key="state" mono className="text-wv-muted" title={state.text}>
              <span
                data-testid={settingsIds.rssFeedState}
                data-fault={state.fault}
              >
                {state.text}
              </span>
            </Cell>,
            <span key="sync" onClick={(event) => event.stopPropagation()}>
              <SecondaryButton
                icon="refresh"
                className="h-7 px-2"
                onClick={() => void sync(feed)}
                testId={settingsIds.rssFeedPoll}
              >
                {t("next.rss.poll")}
              </SecondaryButton>
            </span>,
          ],
        };
      }),
    },
    {
      kind: "table",
      id: "rules",
      title: t("next.rss.rules"),
      columns: "minmax(0, 1fr) 74px 64px minmax(0, 1.4fr) minmax(0, 1fr)",
      headers: [
        t("next.rss.feed"),
        t("next.rss.action"),
        t("next.rss.order"),
        t("next.rss.titleMatches"),
        t("next.rss.filesInto"),
      ],
      empty: t("next.rss.rulesEmpty"),
      touchCards: true,
      // A rule belongs to a feed, so there is nothing to add one to before a feed exists.
      add: {
        label: t("next.rss.addRule"),
        onClick: () => openRule(null),
        disabled: feeds.length === 0,
      },
      onRowClick: (id) => {
        const entry = rules.find(
          (candidate) => String(candidate.rule.id) === id,
        );
        if (entry) {
          openRule(entry.rule);
        }
      },
      rows: rules.map(({ rule, feed }) => ({
        id: String(rule.id),
        searchText: `${feed.name} ${rule.action} ${rule.titleRegex ?? ""} ${rule.categoryOverride ?? ""}`,
        touch: {
          name: rule.titleRegex || t("next.rss.anything"),
          status: (
            <RecordStatus color={rule.enabled ? WV.ok : WV.inert}>
              <span
                className={
                  rule.action === "REJECT" ? "text-wv-error-text" : undefined
                }
                data-testid={settingsIds.rssRuleAction(rule.action)}
              >
                {t(ACTION_LABELS[rule.action])}
              </span>
              {` · ${feed.name}`}
            </RecordStatus>
          ),
          lines: [
            ...(rule.categoryOverride || feed.defaultCategory
              ? [
                  <TouchFact
                    key="category"
                    label={t("next.rss.filesInto")}
                    value={rule.categoryOverride || feed.defaultCategory}
                  />,
                ]
              : []),
            <TouchFact
              key="order"
              label={t("next.rss.order")}
              value={rule.sortOrder}
            />,
          ],
        },
        cells: [
          <span key="feed" className="flex min-w-0 items-center gap-[10px]">
            <Square color={rule.enabled ? WV.ok : WV.inert} />
            <span className="min-w-0 truncate">{feed.name}</span>
          </span>,
          <Cell
            key="action"
            className={
              rule.action === "REJECT"
                ? "text-wv-error-text"
                : "text-wv-secondary"
            }
            testId={settingsIds.rssRuleAction(rule.action)}
          >
            {t(ACTION_LABELS[rule.action])}
          </Cell>,
          <Cell key="order" mono className="text-wv-muted">
            {rule.sortOrder}
          </Cell>,
          <Cell
            key="regex"
            mono
            className="text-wv-secondary"
            title={rule.titleRegex ?? ""}
          >
            {rule.titleRegex || t("next.rss.anything")}
          </Cell>,
          <Cell key="category" className="text-wv-muted">
            {rule.categoryOverride || feed.defaultCategory || "—"}
          </Cell>,
        ],
      })),
    },
    {
      kind: "table",
      id: "seen",
      title: t("next.rss.recentlySeen"),
      note: countLabel(t, "next.rss.remembered", seenItems.length),
      wide: true,
      columns: "minmax(0, 1.6fr) minmax(0, 1fr) 96px 92px minmax(0, 140px)",
      headers: [
        t("next.rss.item"),
        t("next.rss.feed"),
        t("next.rss.decisionColumn"),
        t("next.rss.size"),
        t("next.rss.seen"),
      ],
      empty: t("next.rss.seenEmpty"),
      onRowClick: (id) => {
        const item = seenItems.find(
          (entry) => `${entry.feedId}:${entry.itemId}` === id,
        );
        if (item) {
          setConfirmSeen(item);
        }
      },
      footer:
        seenItems.length > 0 ? (
          <SecondaryButton
            icon="remove"
            onClick={() => setConfirmSeen("all")}
            testId={settingsIds.rssSeenClear}
          >
            {t("next.rss.clearHistory")}
          </SecondaryButton>
        ) : undefined,
      rows: seenItems.map((item) => ({
        id: `${item.feedId}:${item.itemId}`,
        searchText: `${item.itemTitle} ${feedNames.get(item.feedId) ?? ""} ${decisionLabel(t, item.decision)}`,
        touch: {
          name: item.itemTitle,
          mark: "forget",
          lines: [
            <span
              key="decision"
              className={item.error ? "text-wv-error-text" : undefined}
            >
              {[
                decisionLabel(t, item.decision),
                feedNames.get(item.feedId) ?? `#${item.feedId}`,
                ...(item.sizeBytes ? [formatSize(item.sizeBytes)] : []),
                formatDate(item.seenAt),
              ].join(" · ")}
            </span>,
            ...(item.error
              ? [
                  <span key="error" className="text-wv-error-text">
                    {item.error}
                  </span>,
                ]
              : []),
          ],
        },
        cells: [
          <Cell
            key="title"
            className="text-wv-fg"
            title={item.error ?? item.itemTitle}
          >
            {item.itemTitle}
          </Cell>,
          <Cell key="feed" className="text-wv-muted">
            {feedNames.get(item.feedId) ?? `#${item.feedId}`}
          </Cell>,
          <Cell
            key="decision"
            mono
            className={item.error ? "text-wv-error-text" : "text-wv-secondary"}
          >
            {decisionLabel(t, item.decision)}
          </Cell>,
          <Cell key="size" mono className="text-wv-muted">
            {item.sizeBytes ? formatSize(item.sizeBytes) : "—"}
          </Cell>,
          <Cell key="seen" mono className="text-wv-muted">
            {formatDate(item.seenAt)}
          </Cell>,
        ],
      })),
    },
  ];

  // The scripts a feed runs are feed instances, attached in the order they run.
  const feedInstances = (data?.scriptInstances ?? []).filter(
    (instance) => readScriptKind(instance.trigger) === "FEED",
  );
  const feedInstanceName = (id: string) =>
    feedInstances.find((instance) => instance.id === id)?.name ?? id;
  const attached = feedForm.scriptInstanceIds;
  const attachable = feedInstances.filter(
    (instance) => !attached.includes(instance.id),
  );
  const moveAttached = (from: number, to: number) => {
    const next = [...attached];
    const [moved] = next.splice(from, 1);
    if (moved !== undefined) {
      next.splice(to, 0, moved);
    }
    patchFeed({ scriptInstanceIds: next });
  };
  const feedScripts = (
    <div className="flex w-[340px] max-w-full flex-col gap-2">
      {attached.map((id, index) => (
        <div
          key={id}
          role="group"
          aria-label={feedInstanceName(id)}
          className="flex min-w-0 items-center gap-2"
        >
          <span className="w-4 flex-none font-wv-mono text-[11px] text-wv-faint">
            {index + 1}
          </span>
          <span
            className="min-w-0 flex-1 truncate text-[12.5px] text-wv-fg"
            title={feedInstanceName(id)}
          >
            {feedInstanceName(id)}
          </span>
          <SecondaryButton
            className="h-7 px-2"
            title={t("next.postProcessing.moveUp")}
            disabled={index === 0}
            onClick={() => moveAttached(index, index - 1)}
          >
            <Icon name="moveUp" size={13} />
          </SecondaryButton>
          <SecondaryButton
            className="h-7 px-2"
            title={t("next.postProcessing.moveDown")}
            disabled={index === attached.length - 1}
            onClick={() => moveAttached(index, index + 1)}
          >
            <Icon name="moveDown" size={13} />
          </SecondaryButton>
          <SecondaryButton
            className="h-7 px-2"
            title={t("next.common.remove")}
            onClick={() =>
              patchFeed({
                scriptInstanceIds: attached.filter((entry) => entry !== id),
              })
            }
          >
            <Icon name="remove" size={13} />
          </SecondaryButton>
        </div>
      ))}
      {attachable.length > 0 ? (
        <Select
          label={t("next.rss.attachScript")}
          value=""
          className="w-full min-w-0"
          options={[
            { value: "", label: t("next.rss.attachScript") },
            ...attachable.map((instance) => ({
              value: instance.id,
              label:
                instance.name === instance.script
                  ? instance.name
                  : `${instance.name} · ${instance.script}`,
            })),
          ]}
          onChange={(next) => {
            if (next) {
              patchFeed({ scriptInstanceIds: [...attached, next] });
            }
          }}
        />
      ) : null}
      {feedInstances.length === 0 ? (
        <span className="text-[12px] leading-[1.45] text-wv-muted">
          {t("next.rss.noFeedInstances")}
        </span>
      ) : null}
    </div>
  );

  const setFeedPassword = (password: SecretChoice) => {
    clearFeedRefusal("password");
    patchFeed({ password });
  };

  const feedSections: EditorSection[] = [
    {
      id: "feed",
      title: t("next.rss.feed"),
      fields: [
        {
          id: "name",
          label: t("next.rss.name"),
          control: {
            kind: "text",
            mono: false,
            value: feedForm.name,
            onChange: (next) => patchFeed({ name: next }),
          },
        },
        {
          id: "url",
          label: t("next.rss.url"),
          stacked: true,
          control: {
            kind: "custom",
            control: (
              <SecretTextInput
                label={t("next.rss.url")}
                type="url"
                value={feedForm.url}
                secrets={secrets.secrets}
                problem={feedProblem("url")}
                onChange={(url) => {
                  clearFeedRefusal("url");
                  patchFeed({ url });
                }}
                testId={testIds.field("url")}
              />
            ),
          },
        },
        {
          id: "enabled",
          label: t("next.rss.enabled"),
          control: {
            kind: "toggle",
            value: feedForm.enabled && !feedForm.killSwitch,
            disabled: feedForm.killSwitch,
            onChange: (next) => patchFeed({ enabled: next }),
          },
        },
        {
          id: "pollIntervalSecs",
          label: t("next.rss.pollInterval"),
          help: pollHelp(t, feedForm.pollIntervalSecs),
          control: {
            kind: "number",
            value: feedForm.pollIntervalSecs,
            min: 30,
            max: 86400,
            step: 30,
            suffix: t("next.general.seconds"),
            onChange: (next) => patchFeed({ pollIntervalSecs: next }),
          },
        },
        {
          id: "defaultCategory",
          label: t("next.rss.defaultCategory"),
          control: {
            kind: "select",
            value: feedForm.defaultCategory,
            options: categoryOptions,
            onChange: (next) => patchFeed({ defaultCategory: next }),
          },
        },
        ...(scripts
          ? [
              {
                id: "scriptInstanceIds",
                label: t("next.rss.feedScripts"),
                keywords: feedForm.scriptInstanceIds
                  .map(feedInstanceName)
                  .join(" "),
                control: { kind: "custom" as const, control: feedScripts },
              },
            ]
          : []),
        {
          id: "metadata",
          label: t("next.rss.defaultMetadata"),
          control: {
            kind: "textarea",
            value: feedForm.metadata,
            rows: 2,
            placeholder: "site = example",
            onChange: (next) => patchFeed({ metadata: next }),
          },
        },
      ],
    },
    {
      id: "credentials",
      title: t("next.rss.credentials"),
      fields: [
        {
          id: "username",
          label: t("next.rss.username"),
          control: {
            kind: "text",
            secret: true,
            value: feedForm.username,
            onChange: (next) => patchFeed({ username: next }),
          },
        },
        {
          id: "password",
          label: t("next.rss.password"),
          control: {
            kind: "custom",
            control: (
              <SecretField
                id="password"
                label={t("next.rss.password")}
                choice={feedForm.password}
                saved={feedForm.savedSecret}
                choices={secrets}
                problem={feedProblem("password")}
                onChange={setFeedPassword}
              >
                {feedForm.password.kind === "typed" ? (
                  <PasswordInput
                    label={t("next.rss.password")}
                    // A linked one is not kept as a typed one would be.
                    stored={
                      editingFeed?.hasPassword === true &&
                      feedForm.savedSecret === null
                    }
                    edit={feedForm.password.edit}
                    onEdit={(edit) =>
                      setFeedPassword(typedChoice(edit, feedForm.savedSecret))
                    }
                    testId={testIds.field("password")}
                  />
                ) : null}
              </SecretField>
            ),
          },
        },
      ],
    },
    // A saved feed's route is drawn and edited under Networking; a new feed's is chosen here.
    ...(feedId === "new"
      ? [
          {
            id: "routing",
            title: t("next.providers.networkRoute"),
            fields: [
              {
                id: "killSwitch",
                label: t("next.networking.killSwitchNew"),
                control: {
                  kind: "toggle" as const,
                  value: feedForm.killSwitch,
                  onChange: (next: boolean) => patchFeed({ killSwitch: next }),
                },
              },
            ],
            body: feedForm.killSwitch ? undefined : (
              <div className="px-4 py-4 sm:px-6">
                <LoadedRouteEditor
                  kind="RSS"
                  value={feedForm.route ?? defaultRoute()}
                  onChange={(route) => patchFeed({ route })}
                />
              </div>
            ),
          },
        ]
      : []),
  ];

  const ruleFields: FieldSpec[] = [
    ...(ruleId === "new"
      ? [
          {
            id: "feedId",
            label: t("next.rss.feed"),
            control: {
              kind: "select" as const,
              value: String(ruleForm.feedId),
              options: feedOptions,
              onChange: (next: string) => patchRule({ feedId: Number(next) }),
            },
          },
        ]
      : []),
    {
      id: "action",
      label: t("next.rss.action"),
      control: choiceControl({
        kind: "segmented",
        value: ruleForm.action,
        // Match makes cross-seeds of torrents alone; a rule that has it keeps it.
        options: ACTIONS.filter(
          (action) =>
            action !== "MATCH" ||
            (torrents && crossSeeds) ||
            ruleForm.action === "MATCH",
        ).map((action) => ({ value: action, label: t(ACTION_LABELS[action]) })),
        onChange: (next) => patchRule({ action: next }),
      }),
    },
    {
      id: "enabled",
      label: t("next.rss.enabled"),
      control: {
        kind: "toggle",
        value: ruleForm.enabled,
        onChange: (next) => patchRule({ enabled: next }),
      },
    },
    {
      id: "sortOrder",
      label: t("next.rss.order"),
      control: {
        kind: "number",
        value: ruleForm.sortOrder,
        min: 0,
        max: 9999,
        onChange: (next) => patchRule({ sortOrder: next }),
      },
    },
    {
      id: "titleRegex",
      label: t("next.rss.titleMatches"),
      control: {
        kind: "text",
        value: ruleForm.titleRegex,
        placeholder: "^Some\\.Show\\.S02",
        onChange: (next) => patchRule({ titleRegex: next }),
      },
    },
    {
      id: "itemCategories",
      label: t("next.rss.feedCategories"),
      control: {
        kind: "text",
        value: ruleForm.itemCategories,
        placeholder: "5030, 5040",
        onChange: (next) => patchRule({ itemCategories: next }),
      },
    },
    {
      id: "minSizeBytes",
      label: `${t("next.rss.minSize")} (B)`,
      help: sizeHelp(t, ruleForm.minSizeBytes),
      control: {
        kind: "text",
        value: ruleForm.minSizeBytes,
        className: "w-[160px]",
        onChange: (next) => patchRule({ minSizeBytes: next }),
      },
    },
    {
      id: "maxSizeBytes",
      label: `${t("next.rss.maxSize")} (B)`,
      help: sizeHelp(t, ruleForm.maxSizeBytes),
      control: {
        kind: "text",
        value: ruleForm.maxSizeBytes,
        className: "w-[160px]",
        onChange: (next) => patchRule({ maxSizeBytes: next }),
      },
    },
    {
      id: "categoryOverride",
      label: t("next.rss.fileInto"),
      control: {
        kind: "select",
        value: ruleForm.categoryOverride,
        options: categoryOptions,
        onChange: (next) => patchRule({ categoryOverride: next }),
      },
    },
    {
      id: "metadata",
      label: t("next.rss.metadata"),
      control: {
        kind: "textarea",
        value: ruleForm.metadata,
        rows: 2,
        placeholder: "site = example",
        onChange: (next) => patchRule({ metadata: next }),
      },
    },
  ];

  return (
    <>
      <PanelControls>
        <SecondaryButton
          icon="refresh"
          onClick={() => void sync()}
          disabled={feeds.length === 0}
          testId={settingsIds.rssPollAll}
        >
          {t("next.rss.pollAll")}
        </SecondaryButton>
      </PanelControls>

      <SettingsBlocks blocks={blocks} loading={fetching && !data} />

      <RecordEditor
        testId={testIds.dialog("feed")}
        open={feedId !== null}
        title={
          feedId === "new"
            ? t("next.rss.addFeed")
            : (editingFeed?.name ?? t("next.rss.feed"))
        }
        note={
          editingFeed?.routingStatus ? (
            <RoutingState status={editingFeed.routingStatus} />
          ) : undefined
        }
        width={620}
        sections={feedSections}
        error={error ?? secrets.failure}
        busy={busy}
        onSave={() => void passwordCheck.run(saveFeed)}
        onDismiss={() => {
          setError(null);
          setFeedId(null);
        }}
        onDelete={editingFeed ? () => setConfirmFeed(editingFeed) : undefined}
        deleteLabel={t("next.rss.removeFeed")}
      />

      <RecordEditor
        testId={testIds.dialog("rss-rule")}
        open={ruleId !== null}
        title={
          ruleId === "new" ? t("next.rss.addRule") : t("next.rss.editRule")
        }
        note={feedNames.get(ruleForm.feedId) ?? undefined}
        width={620}
        sections={[
          { id: "rule", title: t("next.rss.rule"), fields: ruleFields },
        ]}
        error={error}
        busy={busy}
        onSave={() => void saveRule()}
        onDismiss={() => {
          setError(null);
          setRuleId(null);
        }}
        onDelete={editingRule ? () => setConfirmRule(editingRule) : undefined}
        deleteLabel={t("next.rss.removeRule")}
      />

      <ConfirmDialog
        testId={testIds.dialog("feed-remove")}
        open={confirmFeed !== null}
        title={t("next.rss.removeFeed")}
        note={confirmFeed?.name}
        busy={busy}
        confirmLabel={t("next.rss.removeFeed")}
        body={t("next.rss.removeFeedBody")}
        onConfirm={() => {
          if (confirmFeed) {
            void deleteFeed({ id: confirmFeed.id }).then(() => {
              setConfirmFeed(null);
              setFeedId(null);
              refresh();
            });
          }
        }}
        onDismiss={() => setConfirmFeed(null)}
      />

      <ConfirmDialog
        testId={testIds.dialog("rss-rule-remove")}
        open={confirmRule !== null}
        title={t("next.rss.removeRule")}
        note={
          confirmRule
            ? (feedNames.get(confirmRule.feedId) ?? undefined)
            : undefined
        }
        busy={busy}
        confirmLabel={t("next.rss.removeRule")}
        body={t("next.rss.removeRuleBody")}
        onConfirm={() => {
          if (confirmRule) {
            void deleteRule({ id: confirmRule.id }).then(() => {
              setConfirmRule(null);
              setRuleId(null);
              refresh();
            });
          }
        }}
        onDismiss={() => setConfirmRule(null)}
      />

      <ConfirmDialog
        testId={testIds.dialog(
          confirmSeen === "all" ? "rss-seen-clear" : "rss-seen-forget",
        )}
        open={confirmSeen !== null}
        title={
          confirmSeen === "all"
            ? t("next.rss.clearSeenTitle")
            : t("next.rss.forgetItemTitle")
        }
        note={
          confirmSeen === "all"
            ? countLabel(t, "next.rss.items", seenItems.length)
            : confirmSeen?.itemTitle
        }
        busy={busy}
        confirmLabel={
          confirmSeen === "all"
            ? t("next.rss.clearHistory")
            : t("next.rss.forgetItem")
        }
        body={
          confirmSeen === "all"
            ? t("next.rss.clearSeenBody")
            : t("next.rss.forgetItemBody")
        }
        onConfirm={() => {
          if (confirmSeen === "all") {
            void clearSeenItems({ feedId: null }).then(() => {
              setConfirmSeen(null);
              refresh();
            });
            return;
          }
          if (confirmSeen) {
            void forgetSeenItem({
              feedId: confirmSeen.feedId,
              itemId: confirmSeen.itemId,
            }).then(() => {
              setConfirmSeen(null);
              refresh();
            });
          }
        }}
        onDismiss={() => setConfirmSeen(null)}
      />
      {secrets.editor}
      {/* Last, so it opens over the editor it interrupts. */}
      {passwordCheck.dialog}
    </>
  );
}
