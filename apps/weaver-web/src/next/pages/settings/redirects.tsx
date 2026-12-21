// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Navigate, type RouteObject } from "react-router";
import { SETTINGS_MOVED } from "./panel-list";

/**
 * Settings addresses that have moved, under /settings, each sent on to where
 * it lands now, so existing bookmarks keep working.
 */
export const SETTINGS_REDIRECTS: RouteObject[] = SETTINGS_MOVED.map(
  ([path, to]) => ({
    path,
    element: <Navigate to={`/settings/${to}`} replace />,
  }),
);
