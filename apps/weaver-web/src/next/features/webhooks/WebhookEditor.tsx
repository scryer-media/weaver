// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState, type ReactNode } from "react";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { refusalMessage, type FailedRequest } from "@/lib/refusal";
import { settingsIds, testIds } from "@/next/testids";
import { SecondaryButton, TextField } from "../../components/controls";
import {
  RecordEditor,
  type EditorSection,
} from "../../components/RecordEditor";
import { StoredSecret } from "../../components/StoredSecret";
import { isOneOf } from "../../data/named";
import type { SecretRef } from "../../data/secrets";
import { useTorrentsAvailable } from "../../data/use-torrents-shown";
import { unknownLabel } from "../../i18n/labels";
import type { FieldSpec } from "../../pages/settings/framework";
import {
  needsPasswordCheck,
  usePasswordCheck,
  type CheckedOutcome,
} from "../PasswordCheckDialog";
import { SecretBox, SecretPicker } from "../secrets/SecretPicker";
import {
  useSecretChoices,
  type SecretChoices,
} from "../secrets/useSecretChoices";
import { useWebhookApi } from "./data";
import { EventChecks } from "./EventChecks";
import {
  choiceHeld,
  filledHeaders,
  headerWithoutValue,
  linkedChoice,
  listedEvents,
  lostStoredValue,
  NEW_WEBHOOK,
  offeredFacts,
  routeKey,
  switchedChoice,
  typedChoice,
  webhookForm,
  webhookInput,
  type SecretChoice,
  type SecretEdit,
  type WebhookForm,
} from "./form";
import { HeaderRows, type HeaderRowProblem } from "./HeaderRows";
import { webhookFieldRefusal } from "./refusal";
import { SigningSecretField } from "./SigningSecretField";
import { TemplateField } from "./TemplateField";
import {
  WEBHOOK_CONTENT_TYPES,
  WEBHOOK_METHODS,
  WEBHOOK_ROUTE_KINDS,
  type WebhookDetail,
  type WebhookEventFacts,
  type WebhookRoute,
  type WebhookRouteChoice,
  type WebhookRouteKind,
  type WebhookRow,
  type WebhookSecretField,
  type WebhookSecretProblemCode,
  type WebhookTemplateField,
  type WebhookTemplateProblem,
} from "./types";
import { CONTENT_TYPE_LABELS, secretProblemText } from "./words";

/** What the editor is filled from; the form is what is then typed over it. */
interface Loaded {
  detail: WebhookDetail | null;
  facts: readonly WebhookEventFacts[];
  routes: readonly WebhookRouteChoice[];
}

type TemplateProblems = Record<
  WebhookTemplateField,
  WebhookTemplateProblem | null
>;
const NO_PROBLEMS: TemplateProblems = { ADDRESS: null, BODY: null };

/** The editor of one webhook, saved or new. A stored secret is never shown: it is kept, replaced, cleared or linked to a saved one. */
export function WebhookEditor({
  id,
  onSaved,
  onDismiss,
  onTest,
  onDelete,
}: {
  /** Null for a webhook that is not saved yet. */
  id: number | null;
  onSaved: (webhook: WebhookRow) => void;
  onDismiss: () => void;
  onTest: (webhook: WebhookDetail) => void;
  onDelete: (webhook: WebhookDetail) => void;
}) {
  const t = useTranslate();
  const api = useWebhookApi();
  const torrentsAvailable = useTorrentsAvailable();
  const [loaded, setLoaded] = useState<Loaded | null>(null);
  const [form, setForm] = useState<WebhookForm>(NEW_WEBHOOK);
  const [edited, setEdited] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [templateProblems, setTemplateProblems] = useState(NO_PROBLEMS);
  const [headerProblem, setHeaderProblem] = useState<HeaderRowProblem | null>(
    null,
  );
  // The part whose linked secret kept the webhook from being saved, and why.
  const [secretProblem, setSecretProblem] = useState<{
    field: WebhookSecretField;
    code: WebhookSecretProblemCode;
  } | null>(null);
  const secrets = useSecretChoices();
  const passwordCheck = usePasswordCheck();
  // Asked once per press of Save: a save refused again after the password was
  // checked says why instead of asking in a loop.
  const asked = useRef(false);

  // Filled once: a client that took over from a lost one says nothing over what is typed.
  const filled = useRef(false);

  useEffect(() => {
    if (filled.current) return;
    let live = true;
    const load = async () => {
      const [facts, routes, webhook] = await Promise.all([
        api.webhookEventFacts(),
        api.webhookRoutes(),
        id === null ? null : api.webhook(id),
      ]);
      if (!live) return;
      const failed = (failure: FailedRequest) =>
        setError(refusalMessage(t, failure));
      if (!facts.ok) return failed(facts.error);
      if (!routes.ok) return failed(routes.error);
      if (webhook !== null && !webhook.ok) return failed(webhook.error);
      const detail = webhook === null ? null : webhook.data;
      if (id !== null && detail === null)
        return setError(t("next.webhooks.notFound"));
      filled.current = true;
      setLoaded({ detail, facts: facts.data, routes: routes.data });
      if (detail !== null) setForm(webhookForm(detail));
    };
    void load();
    return () => {
      live = false;
    };
  }, [api, id, t]);

  const patch = (next: Partial<WebhookForm>) => {
    setError(null);
    setEdited(true);
    setForm((current) => ({ ...current, ...next }));
  };
  const setProblem = (
    field: WebhookTemplateField,
    problem: WebhookTemplateProblem | null,
  ) => setTemplateProblems((current) => ({ ...current, [field]: problem }));
  const secretProblemAt = (field: WebhookSecretField) =>
    secretProblem?.field === field ? secretProblem.code : null;
  const clearSecretProblem = (field: WebhookSecretField) =>
    setSecretProblem((current) => (current?.field === field ? null : current));

  const templated = form.body === "TEMPLATE" && form.method !== "GET";
  // A stored address that does not open is typed again before anything is saved.
  const addressSealed =
    loaded?.detail?.address === null && form.address.trim() === "";

  const save = async (): Promise<CheckedOutcome> => {
    const valueless = headerWithoutValue(form.headers);
    if (valueless !== null) {
      setHeaderProblem(valueless);
      return "done";
    }
    const input = webhookInput(form);
    setBusy(true);
    setError(null);
    setTemplateProblems(NO_PROBLEMS);
    setHeaderProblem(null);
    setSecretProblem(null);
    const result = await (id === null
      ? api.addWebhook(input)
      : api.updateWebhook(id, input));
    setBusy(false);
    if (result.ok) {
      onSaved(result.data);
      return "done";
    }
    if (!asked.current && needsPasswordCheck(result.error)) {
      asked.current = true;
      return "password";
    }
    if (!showAtField(result.error)) setError(refusalMessage(t, result.error));
    return "done";
  };

  /** Shows a refusal at the field it names; false for one that names none here. */
  const showAtField = (error: FailedRequest): boolean => {
    const refusal = webhookFieldRefusal(error);
    if (refusal === null) return false;
    switch (refusal.code) {
      case "WEBHOOK_TEMPLATE_INVALID":
        setProblem(refusal.field, refusal.problem);
        return true;
      case "WEBHOOK_HEADER_INVALID": {
        const row = filledHeaders(form.headers)[refusal.problem.index];
        if (row === undefined) return false;
        setHeaderProblem({ key: row.key, problem: refusal.problem });
        return true;
      }
      case "WEBHOOK_SECRET_UNKNOWN":
      case "WEBHOOK_SECRET_UNUSABLE":
        setSecretProblem({ field: refusal.field, code: refusal.code });
        return true;
    }
  };

  /** A field typed into or linked to a saved secret. */
  const secretField = (
    { id, label, refusedAs }: SecretFieldNames,
    choice: SecretChoice,
    saved: SecretRef | null,
    onChange: (next: SecretChoice) => void,
    typed: (edit: SecretEdit, onEdit: (next: SecretEdit) => void) => ReactNode,
  ): FieldSpec => {
    const change = (next: SecretChoice) => {
      clearSecretProblem(refusedAs);
      onChange(next);
    };
    return {
      id,
      label,
      control: {
        kind: "custom",
        control: (
          <SecretField
            id={id}
            label={label}
            choice={choice}
            saved={saved}
            choices={secrets}
            problem={secretProblemAt(refusedAs)}
            onChange={change}
          >
            {choice.kind === "typed"
              ? typed(choice.edit, (edit) => change(typedChoice(edit, saved)))
              : null}
          </SecretField>
        ),
      },
    };
  };

  const sections = (): EditorSection[] => {
    if (loaded === null) return [];
    const facts = offeredFacts(form.events, loaded.facts);
    const passwordSecret = loaded.detail?.passwordSecret ?? null;
    const signingSecret = loaded.detail?.signingSecret ?? null;
    const template = (
      field: WebhookTemplateField,
      label: string,
      value: string,
      onChange: (next: string) => void,
    ) => (
      <TemplateField
        field={field}
        label={label}
        value={value}
        onChange={(next) => {
          setProblem(field, null);
          clearSecretProblem(field);
          onChange(next);
        }}
        multiline={field === "BODY"}
        facts={facts}
        secrets={secrets.secrets}
        events={form.events}
        contentType={form.contentType}
        problem={templateProblems[field]}
        onProblem={(problem) => setProblem(field, problem)}
        secretProblem={secretProblemAt(field)}
      />
    );
    const routes = loaded.routes.map((route) => ({
      value: routeKey(route),
      label: routeLabel(t, route),
    }));
    return [
      {
        id: "webhook",
        title: t("next.webhooks.webhook"),
        fields: [
          {
            id: "webhookName",
            label: t("next.rss.name"),
            control: {
              kind: "text",
              mono: false,
              value: form.name,
              onChange: (name) => patch({ name }),
            },
          },
          {
            id: "webhookEnabled",
            label: t("next.rss.enabled"),
            control: {
              kind: "toggle",
              value: form.enabled,
              onChange: (enabled) => patch({ enabled }),
            },
          },
        ],
      },
      {
        id: "webhookEvents",
        title: t("next.webhooks.events"),
        fields: [],
        body: (
          <EventChecks
            // The stored ones stay for as long as the editor is open, so that
            // one taken out by mistake can be put back.
            offered={listedEvents(loaded.facts, torrentsAvailable, [
              ...(loaded.detail?.events ?? []),
              ...form.events,
            ])}
            chosen={form.events}
            onChange={(events) => {
              // Which facts a template may name goes by the events.
              setTemplateProblems(NO_PROBLEMS);
              patch({ events });
            }}
          />
        ),
      },
      {
        id: "webhookDestination",
        title: t("next.inspector.destination"),
        fields: [
          {
            id: "webhookMethod",
            label: t("next.webhooks.method"),
            control: {
              kind: "segmented",
              value: form.method,
              options: WEBHOOK_METHODS.map((method) => ({
                value: method,
                label: method,
              })),
              onChange: (next) =>
                patch({
                  method: WEBHOOK_METHODS.find((method) => method === next),
                }),
            },
          },
          {
            id: "webhookRoute",
            label: t("next.torrent.route"),
            control: {
              kind: "select",
              value: routeKey(form.route),
              options: routes,
              className: "w-[268px]",
              onChange: (next) => {
                const route = loaded.routes.find(
                  (choice) => routeKey(choice) === next,
                );
                if (route !== undefined) patch({ route: savedRoute(route) });
              },
            },
          },
        ],
        body: template(
          "ADDRESS",
          t("next.dns.address"),
          form.address,
          (address) => patch({ address }),
        ),
      },
      ...(form.method === "GET"
        ? []
        : [
            {
              id: "webhookBody",
              title: t("next.webhooks.body"),
              fields: [
                {
                  id: "webhookBodyKind",
                  label: t("next.webhooks.body"),
                  control: {
                    kind: "segmented" as const,
                    value: form.body,
                    options: [
                      {
                        value: "DEFAULT",
                        label: t("next.postProcessing.timeoutDefault"),
                      },
                      {
                        value: "TEMPLATE",
                        label: t("next.webhooks.bodyTemplate"),
                      },
                    ],
                    onChange: (next: string) =>
                      patch({
                        body: next === "TEMPLATE" ? "TEMPLATE" : "DEFAULT",
                      }),
                  },
                },
                ...(templated
                  ? [
                      {
                        id: "webhookContentType",
                        label: t("next.webhooks.contentType"),
                        control: {
                          kind: "segmented" as const,
                          value: form.contentType,
                          options: WEBHOOK_CONTENT_TYPES.map((type) => ({
                            value: type,
                            label: t(CONTENT_TYPE_LABELS[type]),
                          })),
                          onChange: (next: string) => {
                            setProblem("BODY", null);
                            patch({
                              contentType: WEBHOOK_CONTENT_TYPES.find(
                                (type) => type === next,
                              ),
                            });
                          },
                        },
                      },
                    ]
                  : []),
              ],
              body: templated
                ? template(
                    "BODY",
                    t("next.webhooks.bodyTemplate"),
                    form.template,
                    (body) => patch({ template: body }),
                  )
                : undefined,
            },
          ]),
      {
        id: "webhookHeaders",
        title: t("next.webhooks.headers"),
        fields: [],
        body: (
          <HeaderRows
            rows={form.headers}
            problem={headerProblem}
            secretProblem={secretProblemAt("HEADER")}
            basicLogin={
              form.username !== "" ||
              choiceHeld(form.password, loaded.detail?.hasPassword === true)
            }
            onChange={(headers) => {
              setHeaderProblem(null);
              clearSecretProblem("HEADER");
              patch({ headers });
            }}
          />
        ),
      },
      {
        id: "webhookSecurity",
        title: t("next.settings.panel.security"),
        fields: [
          {
            id: "webhookUsername",
            label: t("next.rss.username"),
            control: {
              kind: "text",
              secret: true,
              value: form.username,
              onChange: (username) => patch({ username }),
            },
          },
          secretField(
            {
              id: "webhookPassword",
              label: t("next.rss.password"),
              refusedAs: "PASSWORD",
            },
            form.password,
            passwordSecret,
            (password) => patch({ password }),
            (edit, onEdit) => (
              <PasswordInput
                label={t("next.rss.password")}
                // A linked one is not kept as a typed one would be.
                stored={
                  loaded.detail?.hasPassword === true && passwordSecret === null
                }
                edit={edit}
                onEdit={onEdit}
                testId={testIds.field("webhookPassword")}
              />
            ),
          ),
          secretField(
            {
              id: "webhookSigningSecret",
              label: t("next.webhooks.signingSecret"),
              refusedAs: "SIGNING_SECRET",
            },
            form.signingSecret,
            signingSecret,
            (next) => patch({ signingSecret: next }),
            (edit, onEdit) => (
              <SigningSecretField
                id="webhookSigningSecret"
                stored={
                  loaded.detail?.hasSigningSecret === true &&
                  signingSecret === null
                }
                edit={edit}
                onEdit={onEdit}
                make={async () => {
                  setError(null);
                  const made = await api.newWebhookSecret();
                  if (made.ok) return made.data;
                  setError(refusalMessage(t, made.error));
                  return null;
                }}
              />
            ),
          ),
        ],
      },
    ];
  };

  const detail = loaded?.detail ?? null;
  return (
    <>
      <RecordEditor
        testId={testIds.dialog("webhook")}
        open
        title={t(id === null ? "next.webhooks.add" : "next.webhooks.edit")}
        width={640}
        busy={busy}
        error={
          error ??
          (addressSealed ? t("next.webhooks.addressSealed") : secrets.failure)
        }
        saveDisabled={
          loaded === null ||
          form.name.trim() === "" ||
          form.address.trim() === "" ||
          form.events.length === 0 ||
          (templated && form.template.trim() === "") ||
          form.headers.some(lostStoredValue)
        }
        onSave={() => {
          asked.current = false;
          void passwordCheck.run(save);
        }}
        onDismiss={onDismiss}
        onDelete={detail === null ? undefined : () => onDelete(detail)}
        deleteLabel={t("next.common.remove")}
        extraActions={
          // A test goes to the webhook as it is saved.
          detail === null || edited ? null : (
            <SecondaryButton
              icon="test"
              onClick={() => onTest(detail)}
              testId={settingsIds.webhookTest}
            >
              {t("next.postProcessing.test")}
            </SecondaryButton>
          )
        }
        sections={sections()}
      />
      {secrets.editor}
      {/* Last, so it opens over the editor it interrupts. */}
      {passwordCheck.dialog}
    </>
  );
}

/** A field that may link a secret: its id, what it is called, and what a refusal calls it. */
interface SecretFieldNames {
  id: string;
  label: string;
  refusedAs: WebhookSecretField;
}

/**
 * A password or signing secret: typed into `children`, or picked from the saved
 * secrets once the box is ticked, with what a refusal said of the picked one.
 */
function SecretField({
  id,
  label,
  choice,
  saved,
  choices,
  problem,
  onChange,
  children,
}: {
  id: string;
  label: string;
  choice: SecretChoice;
  /** The secret it is linked to as saved. */
  saved: SecretRef | null;
  choices: SecretChoices;
  problem: WebhookSecretProblemCode | null;
  onChange: (next: SecretChoice) => void;
  children: ReactNode;
}) {
  const t = useTranslate();
  const testId = testIds.field(id);
  return (
    <div className="flex min-w-0 flex-col items-start gap-[6px] sm:items-end wv-touch:w-full">
      <div className="flex min-w-0 max-w-full flex-wrap items-center gap-2 sm:justify-end">
        {choice.kind === "typed" ? (
          children
        ) : (
          <SecretPicker
            label={label}
            chosen={choice.kind === "linked" ? choice.id : null}
            saved={saved}
            choices={choices}
            onChoose={(chosen) => onChange(linkedChoice(chosen, saved))}
            testId={testId}
          />
        )}
        <SecretBox
          name={label}
          checked={choice.kind !== "typed"}
          onChange={(linked) => onChange(switchedChoice(linked, saved))}
          testId={testIds.option(testId, "secret")}
        />
      </div>
      {problem === null ? null : (
        <span
          role="alert"
          data-problem={problem}
          className="text-[12px] leading-[1.45] text-wv-error-text"
        >
          {secretProblemText(t, problem)}
        </span>
      )}
    </div>
  );
}

/** The password as it is typed: over a stored one, which is kept while it is blank, or into an empty field. */
function PasswordInput({
  label,
  stored,
  edit,
  onEdit,
  testId,
}: {
  label: string;
  stored: boolean;
  edit: SecretEdit;
  onEdit: (next: SecretEdit) => void;
  testId: string;
}) {
  const type = (text: string) => onEdit(text === "" ? undefined : text);
  return stored ? (
    <StoredSecret
      label={label}
      edit={edit}
      password
      onText={type}
      onCleared={(cleared) => onEdit(cleared ? null : undefined)}
      testId={testId}
    />
  ) : (
    <TextField
      label={label}
      type="password"
      secret
      value={edit ?? ""}
      className="w-[268px] max-w-full"
      onChange={type}
      testId={testId}
    />
  );
}

/** What each kind of route is shown as, where it is no feed's: its translation key. */
const ROUTE_LABELS: Record<Exclude<WebhookRouteKind, "RSS_FEED">, string> = {
  OUTBOUND: "next.networking.defaultOutbound",
  CROSS_SEED_SEARCH: "next.crossSeed.route",
};

/** A feed's route goes by the feed's name. */
const routeLabel = (t: Translate, { kind, feedName }: WebhookRouteChoice) => {
  if (feedName !== null) return feedName;
  return isOneOf(WEBHOOK_ROUTE_KINDS, kind) && kind !== "RSS_FEED"
    ? t(ROUTE_LABELS[kind])
    : unknownLabel(t, kind);
};

/** A choice of route without the name it is shown by. */
const savedRoute = ({ kind, feedId }: WebhookRouteChoice): WebhookRoute => ({
  kind,
  feedId,
});
