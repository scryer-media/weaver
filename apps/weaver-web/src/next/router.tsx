// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ComponentType } from "react";
import { createBrowserRouter, Navigate } from "react-router";
import { RouteErrorPage } from "@/lib/error-page";
import { SETTINGS_REDIRECTS } from "./pages/settings/redirects";
import { NextRouteFallback } from "./shell/route-states";

const basename = window.__WEAVER_BASE__ || "/";

/**
 * The interface's route table. Every screen loads on its own the first time it
 * is visited.
 */
function lazyRoute<
  TModule extends Record<string, unknown>,
  TKey extends keyof TModule,
>(importer: () => Promise<TModule>, exportName: TKey) {
  return {
    HydrateFallback: NextRouteFallback,
    lazy: async () => {
      const module = await importer();
      return { Component: module[exportName] as ComponentType };
    },
  };
}

export const nextRouter = createBrowserRouter(
  [
    {
      errorElement: <RouteErrorPage />,
      children: [
        {
          index: true,
          ...lazyRoute(() => import("./pages/DownloadsPage"), "DownloadsPage"),
        },
        {
          path: "history",
          ...lazyRoute(() => import("./pages/HistoryPage"), "HistoryPage"),
        },
        {
          path: "jobs/:id",
          ...lazyRoute(() => import("./pages/JobDetailPage"), "JobDetailPage"),
        },
        {
          path: "monitoring/:dashboard?",
          ...lazyRoute(
            () => import("./pages/monitoring/dashboards"),
            "MonitoringRoute",
          ),
        },
        {
          path: "system-info",
          ...lazyRoute(
            () => import("./pages/SystemInfoPage"),
            "SystemInfoPage",
          ),
        },
        {
          path: "more/:group?",
          ...lazyRoute(() => import("./pages/MorePage"), "MorePage"),
        },
        {
          path: "logs",
          ...lazyRoute(() => import("./pages/LogsPage"), "LogsPage"),
        },
        {
          path: "cross-seeds",
          ...lazyRoute(
            () => import("./pages/CrossSeedsPage"),
            "CrossSeedsPage",
          ),
        },
        {
          path: "i2p-browsing",
          ...lazyRoute(
            () => import("./pages/I2pBrowsingPage"),
            "I2pBrowsingPage",
          ),
        },
        {
          path: "i2p-browsing/site/:host",
          ...lazyRoute(
            () => import("./pages/I2pBrowsingPage"),
            "I2pBrowsingPage",
          ),
        },
        {
          path: "tools/analyzer",
          ...lazyRoute(() => import("./pages/AnalyzerPage"), "AnalyzerPage"),
        },
        {
          path: "upload",
          ...lazyRoute(
            () => import("./features/posting/PostingPage"),
            "PostingRoute",
          ),
        },
        {
          path: "upload/new/:kind",
          ...lazyRoute(
            () => import("./features/posting/PostingPage"),
            "NewUploadRoute",
          ),
        },
        {
          path: "upload/defaults",
          ...lazyRoute(
            () => import("./features/posting/PostingPage"),
            "PostingDefaultsRoute",
          ),
        },
        {
          path: "upload/:id",
          ...lazyRoute(
            () => import("./features/posting/PostingPage"),
            "PostingJobRoute",
          ),
        },
        {
          path: "oauth/authorize",
          ...lazyRoute(
            () => import("./pages/OauthConsentPage"),
            "OauthConsentPage",
          ),
        },
        {
          path: "tools/nzb-analyzer",
          element: <Navigate to="/tools/analyzer" replace />,
        },
        {
          path: "link",
          ...lazyRoute(() => import("./pages/TvLinkPage"), "LinkPage"),
        },
        {
          path: "settings",
          children: [
            {
              index: true,
              ...lazyRoute(
                () => import("./pages/settings/SettingsPage"),
                "SettingsPage",
              ),
            },
            ...SETTINGS_REDIRECTS,
            {
              path: ":panel/*",
              ...lazyRoute(
                () => import("./pages/settings/SettingsPage"),
                "SettingsPage",
              ),
            },
          ],
        },
        // Older paths whose screens now live inside others (the upload page,
        // the standalone server and category editors), and anything else
        // unrecognised, land on Downloads rather than an error page.
        { path: "*", element: <Navigate to="/" replace /> },
      ],
    },
  ],
  { basename },
);
