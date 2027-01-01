// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useEffectEvent, useRef } from "react";
import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { bracketMatching } from "@codemirror/language";
import { lintGutter, setDiagnostics, type Diagnostic } from "@codemirror/lint";
import {
  Annotation,
  Compartment,
  EditorState,
  type Extension,
  type Text,
} from "@codemirror/state";
import {
  drawSelection,
  EditorView,
  highlightActiveLine,
  keymap,
  lineNumbers,
} from "@codemirror/view";
import { useTranslate } from "@/lib/context/translate-context";
import { regoLanguage } from "./rego-language";
import { onTv } from "../../components/tv-frame";
import type { RegoDiagnostic } from "./rules-model";

export type RegoEditorProps = {
  value: string;
  onChange: (value: string) => void;
  /** From the server; line and column are 1-based characters. */
  diagnostics: readonly RegoDiagnostic[];
  readOnly?: boolean;
  testId: string;
};

/** Marks text that came from outside, which is not reported back as an edit. */
const External = Annotation.define<boolean>();

const look = EditorView.theme({
  "&": {
    backgroundColor: "var(--color-wv-input)",
    color: "var(--color-wv-fg)",
    fontSize: "12.5px",
  },
  // A phone browser zooms in on smaller text when it takes the focus.
  "@media (pointer: coarse)": { "&": { fontSize: "16px" } },
  "&.cm-focused": { outline: "none" },
  ".cm-scroller": {
    fontFamily: "var(--font-wv-mono)",
    lineHeight: "1.6",
    minHeight: "240px",
    maxHeight: "60vh",
  },
  ".cm-content": { caretColor: "var(--color-wv-fg)" },
  ".cm-cursor": { borderLeftColor: "var(--color-wv-fg)" },
  ".cm-gutters": {
    backgroundColor: "var(--color-wv-section)",
    color: "var(--color-wv-faint)",
    borderRight: "1px solid var(--color-wv-hairline)",
  },
  ".cm-activeLine": { backgroundColor: "transparent" },
  "&.cm-focused .cm-activeLine": {
    backgroundColor:
      "color-mix(in srgb, var(--color-wv-row-hover) 50%, transparent)",
  },
  "&.cm-focused > .cm-scroller > .cm-selectionLayer .cm-selectionBackground, .cm-selectionBackground":
    { background: "var(--color-wv-segment-active)" },
  "&.cm-focused .cm-matchingBracket": {
    backgroundColor: "var(--color-wv-ok-bg)",
  },
  "&.cm-focused .cm-nonmatchingBracket": {
    backgroundColor: "var(--color-wv-danger-bg)",
  },
  ".cm-tooltip": {
    backgroundColor: "var(--color-wv-chrome)",
    color: "var(--color-wv-fg)",
    border: "1px solid var(--color-wv-control)",
  },
  ".cm-diagnostic-error": {
    borderLeft: "3px solid var(--color-wv-error)",
  },
  ".cm-lintRange-error": {
    backgroundImage: "none",
    textDecoration: "underline wavy var(--color-wv-error)",
    textUnderlineOffset: "3px",
  },
  ".cm-lintRange-active": { backgroundColor: "var(--color-wv-danger-bg)" },
  ".cm-lintPoint-error:after": {
    borderBottomColor: "var(--color-wv-error)",
  },
  ".cm-lint-marker-error": {
    content: "normal",
    borderRadius: "50%",
    backgroundColor: "var(--color-wv-error)",
    transform: "scale(0.6)",
  },
});

/** The TV's focus ring, around the line numbers too and over what scrolls. */
const tvLook = EditorView.theme({
  "&.cm-focused::after": {
    content: '""',
    position: "absolute",
    inset: "0",
    zIndex: "1",
    border: "3px solid var(--color-wv-control-focus)",
    pointerEvents: "none",
  },
});

/** Shows more of the text that way; false once there is no more. */
function readOn({ scrollDOM }: EditorView, way: 1 | -1): boolean {
  const from = scrollDOM.scrollTop;
  scrollDOM.scrollTop = from + way * scrollDOM.clientHeight * 0.6;
  return scrollDOM.scrollTop !== from;
}

/**
 * On a TV the arrows of a remote are the only way to go anywhere. Until OK
 * opens the editor for typing they show the rest of the text and then go on
 * from it. Once open they move the cursor, and lead out where the text ends.
 */
const tvKeys: Record<"held" | "opened", Extension> = {
  held: keymap.of([
    { key: "ArrowUp", run: (view) => readOn(view, -1) },
    { key: "ArrowDown", run: (view) => readOn(view, 1) },
    ...defaultKeymap.filter(({ key }) => key?.startsWith("Arrow") !== true),
  ]),
  opened: keymap.of(
    defaultKeymap.map((binding) =>
      binding.key?.startsWith("Arrow") === true
        ? { ...binding, preventDefault: false }
        : binding,
    ),
  ),
};

function readOnlyExtensions(readOnly: boolean): Extension {
  // Read-only source still takes the focus, so the keyboard can scroll it.
  return readOnly
    ? [
        EditorState.readOnly.of(true),
        EditorView.editable.of(false),
        EditorView.contentAttributes.of({
          tabindex: "0",
          "aria-readonly": "true",
        }),
      ]
    : [];
}

/** `opened` is for a TV: whether OK has opened the editor for typing. */
function settingsFor({
  label,
  readOnly,
  opened,
}: {
  label: string;
  readOnly: boolean;
  opened: boolean;
}): Extension {
  return [
    onTv() ? tvKeys[opened ? "opened" : "held"] : keymap.of(defaultKeymap),
    readOnlyExtensions(readOnly || (onTv() && !opened)),
    // The page's arrows start from what can take the focus.
    onTv() ? EditorView.contentAttributes.of({ tabindex: "0" }) : [],
    EditorView.contentAttributes.of({ "aria-label": label }),
  ];
}

/**
 * Where a diagnostic stands in the source. The server counts characters and
 * the editor UTF-16 units. The source may have changed since it was checked,
 * so a position past the end is brought back into it.
 */
function diagnosticRange(
  doc: Text,
  lineNumber: number,
  column: number | null,
): { from: number; to: number } {
  const line = doc.line(Math.min(Math.max(lineNumber, 1), doc.lines));
  if (column === null) {
    return { from: line.from, to: line.to };
  }
  const characters = Array.from(line.text);
  const before = characters.slice(0, Math.max(column - 1, 0)).join("");
  const from = line.from + before.length;
  const word = /^\w+/.exec(line.text.slice(before.length))?.[0];
  const length = word?.length ?? characters[column - 1]?.length ?? 0;
  return { from, to: Math.min(from + length, line.to) };
}

function placed(
  doc: Text,
  diagnostics: readonly RegoDiagnostic[],
): Diagnostic[] {
  return diagnostics.flatMap(({ line, column, text }) =>
    line === null
      ? []
      : [
          {
            ...diagnosticRange(doc, line, column),
            severity: "error",
            message: text,
          },
        ],
  );
}

/** Rego source with its diagnostics. Load it through `LazyRegoEditor`. */
export default function RegoEditor({
  value,
  onChange,
  diagnostics,
  readOnly = false,
  testId,
}: RegoEditorProps) {
  const t = useTranslate();
  const label = t("next.rules.editor.rego");
  const host = useRef<HTMLDivElement>(null);
  const view = useRef<EditorView | null>(null);
  const settings = useRef(new Compartment());
  const report = useEffectEvent((next: string) => onChange(next));
  const initial = useEffectEvent(() => value);
  const typing = useRef<"held" | "opening" | "opened">("held");

  const configure = (opened: boolean) =>
    view.current?.dispatch({
      effects: settings.current.reconfigure(
        settingsFor({ label, readOnly, opened }),
      ),
    });
  /** The TV's keyboard comes for what is focused once it can be typed in. */
  const open = () => {
    typing.current = "opening";
    configure(true);
    view.current?.contentDOM.blur();
    view.current?.focus();
    typing.current = "opened";
  };

  // The TV's keyboard takes the lower part of the screen, and may take the
  // line being typed with it.
  useEffect(() => {
    if (!onTv()) return;
    const follow = () => {
      const editor = view.current;
      if (editor === null || typing.current !== "opened") return;
      editor.dispatch({
        effects: EditorView.scrollIntoView(editor.state.selection.main.head),
      });
    };
    window.addEventListener("resize", follow);
    return () => window.removeEventListener("resize", follow);
  }, []);

  useEffect(() => {
    if (host.current === null) {
      return;
    }
    const editor = new EditorView({
      parent: host.current,
      state: EditorState.create({
        doc: initial(),
        extensions: [
          lineNumbers(),
          lintGutter(),
          history(),
          drawSelection(),
          highlightActiveLine(),
          bracketMatching(),
          EditorView.lineWrapping,
          // Tab is left to the page, so the keyboard can leave the editor.
          keymap.of(historyKeymap),
          regoLanguage,
          look,
          settings.current.of([]),
          onTv() ? tvLook : [],
          EditorView.updateListener.of((update) => {
            if (
              update.docChanged &&
              !update.transactions.some((entry) => entry.annotation(External))
            ) {
              report(update.state.doc.toString());
            }
          }),
        ],
      }),
    });
    if (onTv()) editor.contentDOM.classList.add("wv-own-ring");
    view.current = editor;
    return () => {
      typing.current = "held";
      view.current = null;
      editor.destroy();
    };
  }, []);

  useEffect(() => {
    view.current?.dispatch({
      effects: settings.current.reconfigure(
        settingsFor({ label, readOnly, opened: typing.current !== "held" }),
      ),
    });
  }, [label, readOnly]);

  useEffect(() => {
    const editor = view.current;
    if (editor !== null && editor.state.doc.toString() !== value) {
      editor.dispatch({
        changes: { from: 0, to: editor.state.doc.length, insert: value },
        annotations: External.of(true),
      });
    }
  }, [value]);

  // After the text, which the positions are counted in.
  useEffect(() => {
    const editor = view.current;
    if (editor !== null) {
      editor.dispatch(
        setDiagnostics(editor.state, placed(editor.state.doc, diagnostics)),
      );
    }
  }, [diagnostics]);

  return (
    <div className="flex min-w-0 flex-col gap-2">
      {diagnostics.map(({ code, line, column, text }, index) => (
        <span
          key={index}
          role="alert"
          data-problem={code}
          className="text-[12px] leading-[1.45] [overflow-wrap:anywhere] text-wv-error-text"
        >
          {line === null ? null : (
            <span className="font-wv-mono">
              {column === null ? line : `${line}:${column}`}{" "}
            </span>
          )}
          {text}
        </span>
      ))}
      <div
        ref={host}
        data-testid={testId}
        onKeyDownCapture={(event) => {
          if (
            !onTv() ||
            readOnly ||
            event.key !== "Enter" ||
            typing.current !== "held"
          )
            return;
          event.preventDefault();
          event.stopPropagation();
          open();
        }}
        onFocus={() => {
          // It also gets the focus of the button that made it, wherever it is.
          if (onTv() && typing.current === "held")
            host.current?.scrollIntoView({ block: "nearest" });
        }}
        onBlur={() => {
          if (typing.current !== "opened") return;
          typing.current = "held";
          configure(false);
        }}
        className="min-w-0 border border-wv-control focus-within:border-wv-control-focus"
      />
    </div>
  );
}
