// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { qrModules, qrPath } from "@/lib/qr";

/** A QR code of `text`; nothing for a text too long for one. */
export function QrCode({
  text,
  label,
  testId,
}: {
  text: string;
  label: string;
  testId?: string;
}) {
  const modules = qrModules(text);
  if (modules === null) return null;
  // White with near-black modules in either appearance, which cameras expect.
  return (
    <div className="size-54 flex-none bg-white p-4.5">
      <svg
        role="img"
        aria-label={label}
        data-testid={testId}
        viewBox={`0 0 ${modules.length} ${modules.length}`}
        shapeRendering="crispEdges"
        className="size-full"
      >
        <path d={qrPath(modules)} fill="#10201c" />
      </svg>
    </div>
  );
}
