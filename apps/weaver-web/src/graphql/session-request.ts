// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

/**
 * What kind of operation a request asks for: the one it names, or its only
 * one. None when it names one it does not hold, or holds several unnamed.
 * Parsed by the client's own parser, so the page carries one.
 */
function requestedOperation(query: string, operationName: unknown) {
  const operations = gql(query).definitions.filter(
    (definition) => definition.kind === "OperationDefinition",
  );
  if (operationName === undefined || operationName === null) {
    return operations.length === 1 ? operations[0].operation : null;
  }
  return (
    operations.find((operation) => operation.name?.value === operationName)
      ?.operation ?? null
  );
}

/** Only a known read may be replayed after refreshing browser credentials. */
export function canRetrySessionRequest(
  input: RequestInfo | URL,
  init?: RequestInit,
): boolean {
  const method = (
    init?.method ?? (input instanceof Request ? input.method : "GET")
  ).toUpperCase();
  if (method === "GET" || method === "HEAD") return true;
  const url = input instanceof Request ? input.url : String(input);
  if (
    method !== "POST" ||
    !/(?:^|\/)graphql(?:\?|$)/.test(url) ||
    typeof init?.body !== "string"
  ) {
    return false;
  }
  try {
    const body = JSON.parse(init.body);
    if (typeof body.query !== "string") return false;
    return requestedOperation(body.query, body.operationName) === "query";
  } catch {
    return false;
  }
}
