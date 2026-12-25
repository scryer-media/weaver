// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import bloom from "@/assets/loaders/bloom-white-160.webp";
import shuttle from "@/assets/loaders/shuttle-white-160.webp";
import threads from "@/assets/loaders/threads-white-160.webp";
import trace from "@/assets/loaders/trace-white-160.webp";
import loadingMarkStill from "@/assets/weaver-loading-still.webp";
import { cn } from "@/lib/utils";

const loadingMarks = [bloom, shuttle, threads, trace];

/**
 * Both interfaces pick a W animation once per mounted indicator.
 *
 * Size it by height alone (`h-4`, `h-8`); the width follows the artwork. The
 * mark is decoration: every caller already says "loading" in text or through a
 * `role="status"` region, so it is hidden from assistive technology. Under
 * reduced motion it shows a static mark.
 *
 * `reveal` holds it back briefly before fading in, for a placeholder that most
 * loads replace before anyone would notice it.
 */
export function LoadingMark({
  className,
  reveal = false,
}: {
  className?: string;
  reveal?: boolean;
}) {
  const [loadingMark] = useState(() => {
    const [value] = crypto.getRandomValues(new Uint8Array(1));
    return loadingMarks[value % loadingMarks.length];
  });

  return (
    <picture className="contents">
      <source
        media="(prefers-reduced-motion: reduce)"
        srcSet={loadingMarkStill}
        width={304}
        height={209}
      />
      <img
        src={loadingMark}
        width={160}
        height={130}
        alt=""
        aria-hidden="true"
        draggable={false}
        className={cn(
          "h-4 w-auto flex-none select-none",
          reveal && "animate-loading-reveal",
          className,
        )}
      />
    </picture>
  );
}
