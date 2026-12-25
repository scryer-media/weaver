// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

/** What every step of the first-run setup is laid out with. */

export function StepBody({
  title,
  children,
  footer,
}: {
  title: string;
  children?: ReactNode;
  footer: ReactNode;
}) {
  return (
    <>
      <div className="flex flex-col gap-5 px-5 py-6 sm:px-7">
        <h1 className="font-wv-title text-[19px] font-semibold text-wv-strong">
          {title}
        </h1>
        {children}
      </div>
      <div className="flex flex-wrap items-center gap-3 border-t border-wv-hairline px-5 py-4 sm:px-7">
        {footer}
      </div>
    </>
  );
}

export function FormField({
  label,
  children,
  className,
}: {
  label: string;
  children: ReactNode;
  className?: string;
}) {
  return (
    <div className={cn("flex min-w-0 flex-col gap-[7px]", className)}>
      <span className="text-[12px] font-medium text-wv-secondary">{label}</span>
      {children}
    </div>
  );
}

export function ErrorLine({ children }: { children: ReactNode }) {
  return (
    <div
      role="alert"
      className="text-[12.5px] leading-[1.45] text-wv-error-text"
    >
      {children}
    </div>
  );
}
