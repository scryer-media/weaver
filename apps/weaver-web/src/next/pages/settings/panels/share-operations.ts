// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useCallback,
  useEffect,
  useEffectEvent,
  useRef,
  useState,
} from "react";
import { useClient, useMutation } from "urql";
import {
  ADD_SMB_SHARE_MUTATION,
  DELETE_SMB_SHARE_MUTATION,
  FIND_SMB_SERVERS_MUTATION,
  SMB_HOST_SHARES_MUTATION,
  SMB_SERVER_SEARCH_QUERY,
  TEST_SMB_SHARE_MUTATION,
  UPDATE_SMB_SHARE_MUTATION,
} from "@/graphql/shares";
import { useTranslate } from "@/lib/context/translate-context";
import { usePageVisible } from "@/lib/page-visible";
import { refusalMessage } from "@/lib/refusal";
import {
  NEW_SMB_SHARE,
  addressProblemKey,
  hostSharesInput,
  parseSmbAddress,
  smbShareForm,
  smbShareInput,
  type SmbAddressProblem,
  type SmbHostShares,
  type SmbHostSharesInput,
  type SmbServerSearch,
  type SmbShare,
  type SmbShareForm,
  type SmbShareTestResult,
} from "@/lib/smb-shares";

/*
 * What the SMB share screens do, apart from how they are drawn: the panel's
 * dialogs and the TV app's screens run the same operations through these.
 */

/** A search for SMB servers on the local network, started as the caller mounts. */
export function useServerSearch() {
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

  return {
    search,
    failure,
    waiting: failure === null && (search === null || running),
    find,
  };
}

/** The shares of a server, as an account sees them, asked for with `list`. */
export function useHostShares() {
  const t = useTranslate();
  const client = useClient();
  const [answer, setAnswer] = useState<SmbHostShares | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [listing, setListing] = useState(false);
  // Only the last question's answer counts, and none once `clear` is called.
  const asked = useRef(0);
  useEffect(
    () => () => {
      asked.current += 1;
    },
    [],
  );

  const clear = () => {
    asked.current += 1;
    setAnswer(null);
    setFailure(null);
    setListing(false);
  };
  const list = async (input: SmbHostSharesInput) => {
    clear();
    const question = asked.current;
    setListing(true);
    const result = await client
      .mutation<{ smbHostShares: SmbHostShares }>(SMB_HOST_SHARES_MUTATION, {
        input,
      })
      .toPromise();
    if (asked.current !== question) {
      return;
    }
    setListing(false);
    if (result.error) {
      setFailure(refusalMessage(t, result.error));
    } else {
      setAnswer(result.data?.smbHostShares ?? null);
    }
  };

  return { answer, failure, listing, list, clear };
}

/** One share being added or edited: its form, and what can be done with it. */
export function useShareEditor({
  saved,
  start = NEW_SMB_SHARE,
  onSaved,
  onRemoved,
}: {
  saved: SmbShare | null;
  /** What a share not saved yet starts from. */
  start?: SmbShareForm;
  onSaved: (id: number | null) => void;
  onRemoved?: () => void;
}) {
  const t = useTranslate();
  const [, addShare] = useMutation<{ addSmbShare: { id: number } }>(
    ADD_SMB_SHARE_MUTATION,
  );
  const [, updateShare] = useMutation(UPDATE_SMB_SHARE_MUTATION);
  const [, deleteShare] = useMutation(DELETE_SMB_SHARE_MUTATION);
  const [, testShare] = useMutation<{ testSmbShare: SmbShareTestResult }>(
    TEST_SMB_SHARE_MUTATION,
  );
  const [opened] = useState<SmbShareForm>(() =>
    saved ? smbShareForm(saved) : start,
  );
  const [form, setForm] = useState(opened);
  const [error, setError] = useState<string | null>(null);
  // What was wrong with the address as it was last sent off, until it is edited.
  const [addressProblem, setAddressProblem] =
    useState<SmbAddressProblem | null>(null);
  const [busy, setBusy] = useState(false);
  const [testing, setTesting] = useState(false);
  const [result, setResult] = useState<SmbShareTestResult | null>(null);
  const [removing, setRemoving] = useState(false);

  const patch = (next: Partial<SmbShareForm>) => {
    // A result is of the share as saved, so it goes once a field is edited.
    setResult(null);
    if (next.address !== undefined) setAddressProblem(null);
    setForm((current) => ({ ...current, ...next }));
  };

  /** The address the form names, or null once what is wrong with it is told. */
  const readAddress = () => {
    const parsed = parseSmbAddress(form.address);
    setAddressProblem(parsed.ok ? null : parsed.problem);
    return parsed.ok ? parsed.address : null;
  };

  /** Saves the form, with `chosen` over what it holds. */
  const save = async (chosen?: Partial<SmbShareForm>) => {
    setError(null);
    const address = readAddress();
    if (address === null) return;
    setBusy(true);
    const input = smbShareInput({ ...form, ...chosen }, address);
    let id = saved?.id ?? null;
    let failed;
    if (saved) {
      failed = (await updateShare({ id: saved.id, input })).error;
    } else {
      const answer = await addShare({ input });
      failed = answer.error;
      id = answer.data?.addSmbShare.id ?? null;
    }
    setBusy(false);
    if (failed) {
      setError(refusalMessage(t, failed));
      return;
    }
    onSaved(id);
  };

  const test = async () => {
    if (!saved) {
      return;
    }
    setTesting(true);
    setError(null);
    setResult(null);
    const answer = await testShare({ id: saved.id });
    setTesting(false);
    if (answer.error) {
      setError(refusalMessage(t, answer.error));
    } else {
      setResult(answer.data?.testSmbShare ?? null);
    }
  };

  const remove = async () => {
    if (!saved) {
      return;
    }
    setBusy(true);
    setError(null);
    const answer = await deleteShare({ id: saved.id });
    setBusy(false);
    setRemoving(false);
    if (answer.error) {
      setError(refusalMessage(t, answer.error));
      return;
    }
    onRemoved?.();
  };

  return {
    form,
    patch,
    error: addressProblem ? t(addressProblemKey(addressProblem)) : error,
    addressProblem,
    readAddress,
    clearError: () => setError(null),
    busy,
    testing,
    result,
    /** A test is of the saved share, so there is none of an edit not saved yet. */
    testable: saved !== null && JSON.stringify(form) === JSON.stringify(opened),
    /** What to ask the form's server for its shares with; null while it says too little. */
    listing: hostSharesInput(form, saved),
    removing,
    setRemoving,
    save,
    test,
    remove,
  };
}
