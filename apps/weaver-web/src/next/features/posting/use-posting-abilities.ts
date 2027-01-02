// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useQuery } from "urql";
import { POSTING_CALLER_SCOPE_QUERY } from "@/graphql/posting";
import type { ApiKeyScope } from "@/lib/api-key-link";
import { postingAbilities, type PostingAbilities } from "./data";

/**
 * What the signed-in key may do on the Upload screens. The scope is read
 * once and shared through the client's cache; until it is read the screens
 * offer nothing that changes a job or a setting.
 */
export function usePostingAbilities(): PostingAbilities & { pending: boolean } {
  const [{ data, fetching }] = useQuery<{ callerScope: ApiKeyScope }>({
    query: POSTING_CALLER_SCOPE_QUERY,
  });
  return { ...postingAbilities(data?.callerScope), pending: fetching && !data };
}
