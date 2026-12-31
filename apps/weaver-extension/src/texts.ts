// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./api.ts";
import type { BrowsingState } from "./browsing.ts";
import type { CatchingState } from "./catching.ts";
import { rateText } from "./format.ts";
import type { LimitFault } from "./limit.ts";
import type { LinkRefusal } from "./linking.ts";
import type { FieldFault } from "./proxy-form.ts";
import type { SendOutcome, SendRefusal } from "./send.ts";
import type { SendLife } from "./sends.ts";
import type { TextKey } from "./text-keys.ts";
import type { Failure, NoAnswer, WireCode } from "./weaver.ts";

/** What the operator reads, from the types. */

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

function codeText(code: WireCode): string {
  switch (code) {
    case "forbidden":
      return text("forbidden");
    case "otherDevicesOff":
      return text("otherDevicesOff");
    case "torrentsOff":
      return text("torrentsOff");
    case "duplicateBlocked":
      return text("duplicateBlocked");
    case "invalidInput":
      return text("invalid");
    case "tooLarge":
      return text("tooLarge");
    case "invalidGrant":
    case "invalidClient":
    case "accessDenied":
    case "unknown":
      return text("refused");
  }
}

/** Null is no limit. */
export function limitText(bytesPerSecond: number | null): string {
  return bytesPerSecond === null ? text("noLimit") : rateText(bytesPerSecond);
}

export function limitFaultText(fault: LimitFault): string {
  switch (fault) {
    case "required":
      return text("required");
    case "invalid":
      return text("invalid");
    case "tooLarge":
      return text("tooLarge");
  }
}

export function failureText(failure: Failure): string {
  switch (failure.kind) {
    case "notLinked":
      return text("notLinked");
    case "linkEnded":
      return text("linkEnded");
    case "refused":
      return codeText(failure.code);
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
      return codeText(why.code);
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
    case "interrupted":
      return text("interrupted");
    case "tooMany":
      return text("tooMany");
    case "notPausable":
      return text("notPausable");
    case "server":
      return codeText(why.code);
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

export function lifeText(life: SendLife): string {
  switch (life.kind) {
    case "fetching":
      return text("fetching");
    case "sending":
      return text("sending");
    case "done":
      return outcomeText(life.outcome);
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
