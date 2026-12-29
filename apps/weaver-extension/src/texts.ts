// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./api.ts";
import type { BrowsingState } from "./browsing.ts";
import type { CatchingState } from "./catching.ts";
import type { LinkRefusal } from "./linking.ts";
import type { FieldFault } from "./proxy-form.ts";
import type { SendOutcome, SendRefusal } from "./send.ts";
import type { Failure, NoAnswer } from "./weaver.ts";

/** What the operator reads, from the types. */

export type TextKey = keyof typeof import("../_locales/en/messages.json");

export function text(key: TextKey): string {
  return api.i18n.getMessage(key);
}

export function stateText({ kind }: BrowsingState): string {
  switch (kind) {
    case "notConfigured":
      return text("notConfigured");
    case "off":
      return text("off");
    case "browsingOff":
      return text("browsingOff");
    case "notListening":
      return text("notListening");
    case "on":
      return text("on");
    case "loginRefused":
      return text("loginRefused");
    case "controlledElsewhere":
      return text("controlledElsewhere");
  }
}

function catchingOffText(
  why: Extract<CatchingState, { kind: "off" }>["why"],
): string {
  switch (why) {
    case "notLinked":
      return text("catchingNotLinked");
    case "switchedOff":
      return text("catchingSwitchedOff");
  }
}

export function catchingText(state: CatchingState): string {
  switch (state.kind) {
    case "on":
      return text("on");
    case "off":
      return `${text("off")} · ${catchingOffText(state.why)}`;
  }
}

function noAnswerText(cause: NoAnswer): string {
  switch (cause) {
    case "timedOut":
      return text("timedOut");
    case "unreachable":
    case "unreadable":
      return text("noAnswer");
  }
}

export function failureText(failure: Failure): string {
  switch (failure.kind) {
    case "notLinked":
      return text("notLinked");
    case "linkEnded":
      return text("linkEnded");
    case "refused":
      return failure.code;
    case "noAnswer":
      return noAnswerText(failure.cause);
  }
}

export function linkRefusalText(why: LinkRefusal): string {
  switch (why.reason) {
    case "notWeaver":
      return text("notWeaver");
    case "addressMismatch":
      return text("addressMismatch");
    case "cancelled":
      return text("cancelled");
    case "notOurAnswer":
      return text("refused");
    case "noAnswer":
      return noAnswerText(why.cause);
    case "refused":
      return why.code;
  }
}

function sendRefusalText(why: SendRefusal): string {
  switch (why.reason) {
    case "notALink":
      return text("notALink");
    case "permissionDenied":
      return text("permissionDenied");
    case "siteRefused":
      return `${text("siteRefused")} (${why.status})`;
    case "fetchFailed":
      return text("fetchFailed");
    case "redirectedAway":
      return text("redirectedAway");
    case "timedOut":
      return text("timedOut");
    case "tooLarge":
      return text("tooLarge");
    case "notADownload":
      return text("notADownload");
    case "notLinked":
      return text("notLinked");
    case "noAnswer":
      return text("noAnswer");
    case "server":
      return why.code;
  }
}

export function outcomeText(outcome: SendOutcome): string {
  switch (outcome.kind) {
    case "added":
      return text("added");
    case "alreadyAdded":
      return text("alreadyAdded");
    case "refused":
      return sendRefusalText(outcome.why);
  }
}

export function faultText(fault: FieldFault): string {
  switch (fault) {
    case "required":
      return text("required");
    case "invalid":
      return text("invalid");
  }
}
