// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The icons, each drawn in the colour of the text around it. */

type Shape =
  | { kind: "path"; d: string }
  | { kind: "circle"; cx: number; cy: number; r: number }
  | { kind: "rect"; x: number; y: number; width: number; height: number };

const path = (d: string): Shape => ({ kind: "path", d });
const RING: Shape = { kind: "circle", cx: 12, cy: 12, r: 10 };

const ICONS = {
  settings: [
    path(
      "M9.671 4.136a2.34 2.34 0 0 1 4.659 0 2.34 2.34 0 0 0 3.319 1.915 2.34 2.34 0 0 1 2.33 4.033 2.34 2.34 0 0 0 0 3.831 2.34 2.34 0 0 1-2.33 4.033 2.34 2.34 0 0 0-3.319 1.915 2.34 2.34 0 0 1-4.659 0 2.34 2.34 0 0 0-3.32-1.915 2.34 2.34 0 0 1-2.33-4.033 2.34 2.34 0 0 0 0-3.831A2.34 2.34 0 0 1 6.35 6.051a2.34 2.34 0 0 0 3.319-1.915",
    ),
    { kind: "circle", cx: 12, cy: 12, r: 3 },
  ],
  back: [path("m12 19-7-7 7-7"), path("M19 12H5")],
  pause: [
    { kind: "rect", x: 14, y: 3, width: 5, height: 18 },
    { kind: "rect", x: 5, y: 3, width: 5, height: 18 },
  ],
  resume: [
    path(
      "M5 5a2 2 0 0 1 3.008-1.728l11.997 6.998a2 2 0 0 1 .003 3.458l-12 7A2 2 0 0 1 5 19z",
    ),
  ],
  more: [path("m6 9 6 6 6-6")],
  edit: [
    path(
      "M21.174 6.812a1 1 0 0 0-3.986-3.987L3.842 16.174a2 2 0 0 0-.5.83l-1.321 4.352a.5.5 0 0 0 .623.622l4.353-1.32a2 2 0 0 0 .83-.497z",
    ),
    path("m15 5 4 4"),
  ],
  fetching: [
    path("M12 15V3"),
    path("M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"),
    path("m7 10 5 5 5-5"),
  ],
  sending: [
    path(
      "M14.536 21.686a.5.5 0 0 0 .937-.024l6.5-19a.496.496 0 0 0-.635-.635l-19 6.5a.5.5 0 0 0-.024.937l7.93 3.18a2 2 0 0 1 1.112 1.11z",
    ),
    path("m21.854 2.147-10.94 10.939"),
  ],
  added: [RING, path("m9 12 2 2 4-4")],
  alreadyAdded: [RING, path("M8 12h8")],
  refused: [RING, path("m15 9-6 6"), path("m9 9 6 6")],
} as const satisfies Record<string, readonly Shape[]>;

export type IconName = keyof typeof ICONS;

/** The one reading of an icon's name as a page writes it. */
export function toIconName(name: string | undefined): IconName | null {
  const isName = (text: string): text is IconName => Object.hasOwn(ICONS, text);
  return name !== undefined && isName(name) ? name : null;
}

const SVG = "http://www.w3.org/2000/svg";

function draw(kind: string, fields: Record<string, string | number>) {
  const element = document.createElementNS(SVG, kind);
  for (const [name, value] of Object.entries(fields)) {
    element.setAttribute(name, String(value));
  }
  return element;
}

export function icon(name: IconName): Element {
  const svg = draw("svg", {
    viewBox: "0 0 24 24",
    fill: "none",
    stroke: "currentColor",
    "stroke-width": 1.75,
    "stroke-linecap": "round",
    "stroke-linejoin": "round",
    "aria-hidden": "true",
    class: "icon",
  });
  const shapes: readonly Shape[] = ICONS[name];
  svg.append(...shapes.map(({ kind, ...fields }) => draw(kind, fields)));
  return svg;
}
