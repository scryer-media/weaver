// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMemo, useState, type ReactNode } from "react";
import { useQuery } from "urql";
import { SECRET_NAMES_QUERY } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { sortedSecrets, type SecretRef } from "../../data/secrets";
import { SecretEditor } from "../../pages/settings/panels/SecretEditor";

export interface SecretChoices {
  /** Every saved secret, in the order a picker lists them. */
  secrets: readonly SecretRef[];
  /** Why the list could not be read. */
  failure: string | null;
  /** Opens the editor of a new secret; `then` is given it once it is saved. */
  create: (then: (secret: SecretRef) => void) => void;
  /** The editor of a new secret, to be drawn after the editor it opens over. */
  editor: ReactNode;
}

/**
 * The saved secrets an editor offers, read afresh as it opens and not before:
 * an editor that is mounted shut passes `paused`.
 */
export function useSecretChoices(paused = false): SecretChoices {
  const t = useTranslate();
  const [{ data, error }] = useQuery<{ secrets: SecretRef[] }>({
    query: SECRET_NAMES_QUERY,
    requestPolicy: "cache-and-network",
    pause: paused,
  });
  // Secrets created from this editor, until the list is read again.
  const [created, setCreated] = useState<SecretRef[]>([]);
  // What is waiting for the secret being created.
  const [waiting, setWaiting] = useState<{
    then: (secret: SecretRef) => void;
  } | null>(null);
  const secrets = useMemo(() => {
    const listed = data?.secrets ?? [];
    return sortedSecrets([
      ...listed,
      ...created.filter(({ id }) => !listed.some((own) => own.id === id)),
    ]);
  }, [data?.secrets, created]);

  return {
    secrets,
    failure: error ? refusalMessage(t, error) : null,
    create: (then) => setWaiting({ then }),
    editor:
      waiting === null ? null : (
        <SecretEditor
          target={{ mode: "new" }}
          onSaved={(secret) => {
            setCreated((current) => [...current, secret]);
            waiting.then(secret);
            setWaiting(null);
          }}
          onDismiss={() => setWaiting(null)}
        />
      ),
  };
}
