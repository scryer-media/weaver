// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { i2pSavedIcon } from "@/lib/i2p";
import { cn } from "@/lib/utils";
import { Icon } from "../components/icons";

/** The room an icon has: as in a tab, or in a tile. */
const SIZES = {
  row: { room: "size-4", image: 16, mark: 15 },
  tile: { room: "size-6", image: 24, mark: 24 },
} as const;

/** A site's saved icon, or what stands for one. Its room is the same for all. */
export function I2pSiteIcon({
  icon,
  size,
}: {
  icon: string | null;
  size: keyof typeof SIZES;
}) {
  const [failed, setFailed] = useState<string | null>(null);
  const { room, image, mark } = SIZES[size];
  const address = i2pSavedIcon(icon, document.baseURI, failed);
  return (
    <span
      className={cn(
        "flex flex-none items-center justify-center text-wv-muted",
        room,
      )}
    >
      {address === null ? (
        <Icon name="egress" size={mark} />
      ) : (
        <img
          src={address}
          alt=""
          width={image}
          height={image}
          className={cn("object-contain", room)}
          onError={() => setFailed(address)}
        />
      )}
    </span>
  );
}
