// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useCallback,
  useEffect,
  useEffectEvent,
  useRef,
  useState,
} from "react";
import { useClient, useMutation, type Client, type CombinedError } from "urql";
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
  type SmbShareInput,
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

/** What a test came to: the server's answer, or the error that kept it from one. */
interface ShareTest {
  result: SmbShareTestResult | null;
  error?: CombinedError;
}

/**
 * Tests a share as it is typed, without keeping it. The server tests only a
 * share it has, so it is given one for the length of the test; one it would not
 * let go of goes before the next.
 */
function shareInputTester(client: Client) {
  let given: number | null = null;
  const drop = async (): Promise<CombinedError | undefined> => {
    if (given === null) return undefined;
    const { error } = await client
      .mutation(DELETE_SMB_SHARE_MUTATION, { id: given })
      .toPromise();
    if (!error) given = null;
    return error;
  };
  return async (input: SmbShareInput): Promise<ShareTest> => {
    const held = await drop();
    if (held) return { result: null, error: held };
    const added = await client
      .mutation<{ addSmbShare: { id: number } }>(ADD_SMB_SHARE_MUTATION, {
        input,
      })
      .toPromise();
    if (!added.data) return { result: null, error: added.error };
    given = added.data.addSmbShare.id;
    const tested = await client
      .mutation<{ testSmbShare: SmbShareTestResult }>(TEST_SMB_SHARE_MUTATION, {
        id: given,
      })
      .toPromise();
    const left = await drop();
    return {
      result: tested.data?.testSmbShare ?? null,
      error: tested.error ?? left,
    };
  };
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
  const client = useClient();
  const [testInput] = useState(() => shareInputTester(client));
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

  /** Runs a test and shows what it came to; null when it had no answer. */
  const ask = async (
    asking: Promise<ShareTest>,
  ): Promise<SmbShareTestResult | null> => {
    setTesting(true);
    const { result, error: failed } = await asking;
    setTesting(false);
    told.current = !failed && result !== null;
    if (failed) setError(refusalMessage(t, failed));
    setResult(result);
    return failed ? null : result;
  };
  const askSaved = async (id: number): Promise<ShareTest> => {
    const answer = await testShare({ id });
    return { result: answer.data?.testSmbShare ?? null, error: answer.error };
  };

  /**
   * Saves the form, with `chosen` over what it holds. A share not saved yet is
   * tested first, and one that does not pass is saved only when that is asked
   * for again with the answer on the screen. True while the answer waits there.
   */
  const save = async (chosen?: Partial<SmbShareForm>): Promise<boolean> => {
    setError(null);
    const address = readAddress();
    if (address === null) return false;
    const next = { ...form, ...chosen };
    setForm(next);
    const input = smbShareInput(next, address);
    setBusy(true);
    if (saved === null && (chosen !== undefined || !told.current)) {
      setResult(null);
      const result = await ask(testInput(input));
      if (result?.outcome !== "OK" || left.current) {
        setBusy(false);
        return result !== null && !left.current;
      }
    }
    const answer = saved
      ? await updateShare({ id: saved.id, input })
      : await addShare({ input });
    setBusy(false);
    if (answer.error) setError(refusalMessage(t, answer.error));
    else onSaved(saved?.id ?? answer.data?.addSmbShare.id ?? null);
    return false;
  };

  const test = async () => {
    setError(null);
    setResult(null);
    if (saved !== null) {
      await ask(askSaved(saved.id));
      return;
    }
    const address = readAddress();
    if (address === null) return;
    setBusy(true);
    await ask(testInput(smbShareInput(form, address)));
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
