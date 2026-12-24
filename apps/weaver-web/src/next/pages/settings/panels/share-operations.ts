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
  type SmbAddress,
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
  /** The share's id on the server, null while it is not there. */
  const kept = useRef(saved?.id ?? null);
  /** Whether the form as it stands has been tested, and what came of it told. */
  const told = useRef(false);
  // A new share whose form is left during its test is not saved after it.
  const left = useRef(false);
  useEffect(() => {
    left.current = false;
    return () => {
      left.current = true;
    };
  }, []);

  const patch = (next: Partial<SmbShareForm>) => {
    // A result is of the form as it was tested, so it goes once a field is edited.
    setResult(null);
    told.current = false;
    if (next.address !== undefined) setAddressProblem(null);
    setForm((current) => ({ ...current, ...next }));
  };

  /** The address the form names, or null once what is wrong with it is told. */
  const readAddress = () => {
    const parsed = parseSmbAddress(form.address);
    setAddressProblem(parsed.ok ? null : parsed.problem);
    return parsed.ok ? parsed.address : null;
  };

  /** Keeps the form as the share's settings on the server; true once it has. */
  const keep = async (
    next: SmbShareForm,
    address: SmbAddress,
  ): Promise<boolean> => {
    const input = smbShareInput(next, address);
    let failed;
    if (kept.current !== null) {
      failed = (await updateShare({ id: kept.current, input })).error;
    } else {
      const answer = await addShare({ input });
      failed = answer.error;
      kept.current = answer.data?.addSmbShare.id ?? null;
    }
    if (failed) setError(refusalMessage(t, failed));
    return failed === undefined;
  };
  /** Takes a share kept only for its test away again. */
  const drop = async () => {
    if (kept.current === null) return;
    const { error: failed } = await deleteShare({ id: kept.current });
    if (failed) setError(refusalMessage(t, failed));
    else kept.current = null;
  };
  /** What a test of the share kept on the server came to; null when it was refused. */
  const ask = async (): Promise<SmbShareTestResult | null> => {
    setTesting(true);
    const answer = await testShare({ id: kept.current });
    setTesting(false);
    told.current = true;
    if (answer.error) setError(refusalMessage(t, answer.error));
    const result = answer.data?.testSmbShare ?? null;
    setResult(result);
    return result;
  };

  /**
   * Saves the form, with `chosen` over what it holds. A share not saved yet is
   * tested first, and one that does not pass is kept only when it is saved
   * again with that answer on the screen. True while the answer waits there.
   */
  const save = async (chosen?: Partial<SmbShareForm>): Promise<boolean> => {
    setError(null);
    const address = readAddress();
    if (address === null) return false;
    const next = { ...form, ...chosen };
    setForm(next);
    const untested = saved === null && (chosen !== undefined || !told.current);
    if (untested) setResult(null);
    setBusy(true);
    let waits = false;
    let done = await keep(next, address);
    if (done && untested) {
      waits = (await ask())?.outcome !== "OK";
      if (waits || left.current) {
        await drop();
        done = false;
      }
    }
    setBusy(false);
    if (done) onSaved(kept.current);
    return waits && !left.current;
  };

  const test = async () => {
    setError(null);
    setResult(null);
    if (saved !== null) {
      await ask();
      return;
    }
    // The server tests a share it has, so one not saved yet is there only for that long.
    const address = readAddress();
    if (address === null) return;
    setBusy(true);
    if (await keep(form, address)) {
      await ask();
      await drop();
    }
    setBusy(false);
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
    /** A saved share is tested as it is saved, so there is no test of an edit to it. */
    testable:
      saved === null
        ? [form.name, form.address, form.share].every(
            (value) => value.trim() !== "",
          )
        : JSON.stringify(form) === JSON.stringify(opened),
    /** What to ask the form's server for its shares with; null while it says too little. */
    listing: hostSharesInput(form, saved),
    removing,
    setRemoving,
    save,
    test,
    remove,
  };
}
