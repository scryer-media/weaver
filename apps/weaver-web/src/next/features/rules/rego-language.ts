// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Extension } from "@codemirror/state";
import {
  Decoration,
  EditorView,
  ViewPlugin,
  type DecorationSet,
  type ViewUpdate,
} from "@codemirror/view";

/** Colours for Rego source. */

type RegoTokenKind =
  "comment" | "string" | "number" | "keyword" | "constant" | "root" | "call";

type RegoToken = { from: number; to: number; kind: RegoTokenKind };

const KEYWORDS: ReadonlySet<string> = new Set([
  "as",
  "contains",
  "default",
  "else",
  "every",
  "if",
  "import",
  "in",
  "not",
  "package",
  "some",
  "with",
]);
const CONSTANTS: ReadonlySet<string> = new Set(["true", "false", "null"]);
const ROOTS: ReadonlySet<string> = new Set(["input", "data"]);

/**
 * One alternative for each kind of text, tried in this order. A string or raw
 * string left open runs to the end of its line, or of the source.
 */
const TOKEN =
  /(#.*)|("(?:[^"\\\n]|\\.)*"?|`[^`]*`?)|((?<![\w.])\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|((?<!\w)[A-Za-z_]\w*)/g;

function wordKind(
  source: string,
  word: string,
  from: number,
): RegoTokenKind | null {
  // After a dot a word is a key, or the end of a function's name.
  const key = source[from - 1] === ".";
  if (!key) {
    if (KEYWORDS.has(word) && source[from + word.length] !== "(") {
      return "keyword";
    }
    if (CONSTANTS.has(word)) {
      return "constant";
    }
    if (ROOTS.has(word)) {
      return "root";
    }
  }
  return source[from + word.length] === "(" ? "call" : null;
}

/** The parts of Rego source that take a colour, in order. */
export function regoTokens(source: string): RegoToken[] {
  const tokens: RegoToken[] = [];
  for (const match of source.matchAll(TOKEN)) {
    const [text, comment, string, number, word] = match;
    const from = match.index;
    const kind =
      comment !== undefined
        ? "comment"
        : string !== undefined
          ? "string"
          : number !== undefined
            ? "number"
            : word !== undefined
              ? wordKind(source, word, from)
              : null;
    if (kind !== null) {
      tokens.push({ from, to: from + text.length, kind });
    }
  }
  return tokens;
}

const MARKS: Readonly<Record<RegoTokenKind, Decoration>> = {
  comment: Decoration.mark({ class: "cm-rego-comment" }),
  string: Decoration.mark({ class: "cm-rego-string" }),
  number: Decoration.mark({ class: "cm-rego-number" }),
  keyword: Decoration.mark({ class: "cm-rego-keyword" }),
  constant: Decoration.mark({ class: "cm-rego-constant" }),
  root: Decoration.mark({ class: "cm-rego-root" }),
  call: Decoration.mark({ class: "cm-rego-call" }),
};

function decorate(view: EditorView): DecorationSet {
  return Decoration.set(
    regoTokens(view.state.doc.toString()).map((token) =>
      MARKS[token.kind].range(token.from, token.to),
    ),
  );
}

const highlighter = ViewPlugin.fromClass(
  class {
    decorations: DecorationSet;

    constructor(view: EditorView) {
      this.decorations = decorate(view);
    }

    update(update: ViewUpdate) {
      if (update.docChanged) {
        this.decorations = decorate(update.view);
      }
    }
  },
  { decorations: (plugin) => plugin.decorations },
);

const colours = EditorView.theme({
  ".cm-rego-comment": { color: "var(--color-wv-faint)", fontStyle: "italic" },
  ".cm-rego-string": { color: "var(--color-wv-green)" },
  ".cm-rego-number": { color: "var(--color-wv-gold)" },
  ".cm-rego-keyword": { color: "var(--color-wv-violet)" },
  ".cm-rego-constant": { color: "var(--color-wv-gold)" },
  ".cm-rego-root": { color: "var(--color-wv-info)" },
  ".cm-rego-call": { color: "var(--color-wv-teal)" },
});

export const regoLanguage: Extension = [highlighter, colours];
