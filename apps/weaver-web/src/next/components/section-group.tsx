// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { Card, GroupHeading } from "./cards";
import { SectionHeader } from "./chrome";
import { useTouchLayout } from "./use-touch-layout";

/**
 * A titled run of rows: a section band at full width, and a heading over a
 * card of its own on a touch screen. The note is left out on a touch screen.
 */
export function SectionGroup({
  label,
  note,
  children,
}: {
  label: string;
  note?: ReactNode;
  children: ReactNode;
}) {
  const touch = useTouchLayout();
  if (!touch) {
    return (
      <>
        <SectionHeader label={label} note={note} />
        {children}
      </>
    );
  }
  return (
    <>
      <GroupHeading>{label}</GroupHeading>
      <Card className="mb-2 [&>*:last-child]:border-b-0">{children}</Card>
    </>
  );
}
