// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  configuredServer,
  expect,
  metricValue,
  metrics,
  nntpBodyMetrics,
  nntpConnectionMetrics,
  postMultipartProbeArticle,
  requiredMetricValue,
  resetNntpMetrics,
  setNntpChaos,
  submitProbeNzb,
  test,
  updateConfiguredServer,
} from "./helpers";

type ProviderCapStage = "initial" | "restart-verify" | "recover";

const stage = (process.env.E2E_WEAVER_PROVIDER_CAP_STAGE || "initial") as ProviderCapStage;
const unlimitedQuota = {
  enabled: false,
  limitBytes: 0,
  period: "ONE_TIME",
  resetTimeMinutesLocal: 0,
  weeklyResetWeekday: "MON",
  monthlyResetDay: 1,
};
const labels = { server: "nntp:119" };
const providerConnectionLimit = 2;

test(`provider connection cap behavior: ${stage}`, async ({ request }) => {
  switch (stage) {
    case "initial":
      await configureAndProveHoldoff(request, "initial");
      return;
    case "restart-verify":
      await provePersistedConfigurationAndHoldoff(request);
      return;
    case "recover":
      await proveProviderCapRecovery(request);
      return;
    default:
      throw new Error(`unsupported E2E_WEAVER_PROVIDER_CAP_STAGE ${JSON.stringify(stage)}`);
  }
});

async function configureAndProveHoldoff(
  request: Parameters<typeof metrics>[0],
  suffix: string,
) {
  await updateConfiguredServer(request, "nntp", {
    active: false,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  await updateConfiguredServer(request, "nntp2", {
    active: false,
    connections: 4,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  const articles = await createProbeArticles(`weaver-provider-cap-${suffix}`);
  await resetNntpMetrics();
  // Keep the admitted lanes occupied so the surplus attempts all meet the
  // provider ceiling instead of racing each other for the same free slot.
  await setNntpChaos(`max_conns=${providerConnectionLimit},slow_body=5`);
  await updateConfiguredServer(request, "nntp", {
    active: true,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  const lifetimeBefore = await runningServerLifetimeBytes(request);
  expect(
    await submitProbeNzb(
      request,
      `weaver-provider-cap-${suffix}`,
      articles,
      {},
      "single-multipart-file",
    ),
  ).toMatchObject({ accepted: true });
  await expectProviderOverLimitHoldoff(request);
  await expectWeaverProbeBytes(request, lifetimeBefore, articles);
  await assertBoundedProviderRejections(request);
  await expectProbeTransfers(articles.length);

  // Leave the server configured and active under the provider cap so the
  // harness restart exercises persisted configuration and a fresh holdoff.
  await updateConfiguredServer(request, "nntp", {
    active: true,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
}

async function provePersistedConfigurationAndHoldoff(
  request: Parameters<typeof metrics>[0],
) {
  await configuredServer(request, "nntp");
  const body = await metrics(request);
  expect(metricValue(body, "weaver_server_connections_configured", labels)).toBe(12);

  // Free one provider connection for controlled article injection, then let
  // the restarted Weaver meet the same provider-side limit under traffic.
  await updateConfiguredServer(request, "nntp", {
    active: false,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  await expectNoProviderConnections();
  const articles = await createProbeArticles("weaver-provider-cap-restart");
  await resetNntpMetrics();
  await updateConfiguredServer(request, "nntp", {
    active: true,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  const lifetimeBefore = await runningServerLifetimeBytes(request);
  expect(
    await submitProbeNzb(
      request,
      "weaver-provider-cap-restart",
      articles,
      {},
      "single-multipart-file",
    ),
  ).toMatchObject({ accepted: true });
  await expectProviderOverLimitHoldoff(request);
  await expectWeaverProbeBytes(request, lifetimeBefore, articles);
  await assertBoundedProviderRejections(request);
  await expectProbeTransfers(articles.length);
}

async function proveProviderCapRecovery(request: Parameters<typeof metrics>[0]) {
  await updateConfiguredServer(request, "nntp", {
    active: false,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  await expectNoProviderConnections();
  await setNntpChaos("slow_body=5");
  const articles = await createProbeArticles("weaver-provider-cap-recovered");
  await resetNntpMetrics();
  await updateConfiguredServer(request, "nntp", {
    active: true,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  expect(
    await submitProbeNzb(
      request,
      "weaver-provider-cap-recovered",
      articles,
      {},
      "single-multipart-file",
    ),
  ).toMatchObject({ accepted: true });

  // Reactivation builds a new pool, so no holdoff is carried over and the
  // full configured connection count is available again.
  await expect
    .poll(async () => {
      const body = await metrics(request);
      const configured = metricValue(body, "weaver_server_connections_configured", labels);
      const holdoffUntil = metricValue(
        body,
        "weaver_server_capacity_penalty_until_epoch_ms",
        labels,
      );
      return configured === 12 && holdoffUntil === 0;
    }, { timeout: 30_000, intervals: [500, 1_000, 2_000] })
    .toBeTruthy();
  await expectProbeTransfers(articles.length);
  const provider = await nntpConnectionMetrics();
  expect(provider.configured_limit).toBe(0);
  expect(provider.peak_active).toBeGreaterThan(providerConnectionLimit);
}

// Weaver answers a server change before its sockets to that server close,
// and the provider still holds its cap from the stage before. The test's
// own connections are made once the provider counts none of Weaver's. The
// provider counts every session, the one that reads the count included, so
// that one is taken off.
async function expectNoProviderConnections() {
  await expect
    .poll(async () => (await nntpConnectionMetrics()).active - 1, {
      message: "the deactivated server nntp:119 should hold no provider connection",
    })
    .toBe(0);
}

async function createProbeArticles(prefix: string) {
  const bytesPerArticle = 8 * 1024;
  const articles = Array.from({ length: 48 }, (_, index) => ({
    messageId: `${prefix}-${index}@e2e.invalid`,
    bytes: bytesPerArticle,
  }));
  for (const [index, article] of articles.entries()) {
    await postMultipartProbeArticle(article.messageId, article.bytes, {
      filename: `${prefix}.bin`,
      number: index + 1,
      total: articles.length,
      begin: index * bytesPerArticle + 1,
      end: (index + 1) * bytesPerArticle,
      totalBytes: articles.length * bytesPerArticle,
    });
  }
  return articles;
}

// The provider refusal parks new connections behind a deadline and leaves the
// operator's configured count alone; the lanes it already admitted keep the
// download moving.
async function expectProviderOverLimitHoldoff(request: Parameters<typeof metrics>[0]) {
  await expect
    .poll(async () => {
      const body = await metrics(request);
      const configured = metricValue(
        body,
        "weaver_server_connections_configured",
        labels,
      );
      const holdoffUntil = metricValue(
        body,
        "weaver_server_capacity_penalty_until_epoch_ms",
        labels,
      );
      return configured === 12 && holdoffUntil !== undefined && holdoffUntil > 0;
    }, { timeout: 60_000, intervals: [500, 1_000, 2_000] })
    .toBeTruthy();
}

async function assertBoundedProviderRejections(request: Parameters<typeof metrics>[0]) {
  await updateConfiguredServer(request, "nntp", {
    active: false,
    connections: 12,
    maxDownloadSpeed: 0,
    downloadQuota: unlimitedQuota,
  });
  const provider = await nntpConnectionMetrics();
  expect(provider.configured_limit).toBe(providerConnectionLimit);
  expect(provider.rejected).toBeGreaterThan(0);
  expect(provider.peak_active).toBeLessThanOrEqual(providerConnectionLimit);
  // The first burst can meet the provider limit once per configured lane;
  // after that the holdoff answers every dispatch locally, so the provider
  // must not see attempts pile up across the window.
  expect(provider.attempted).toBeLessThanOrEqual(3 * 12);
}

async function expectProbeTransfers(count: number) {
  await expect
    .poll(async () => (await nntpBodyMetrics()).body_transfers, {
      timeout: 60_000,
      intervals: [250, 500, 1_000, 2_000],
    })
    .toBe(count);
}

// The server's lifetime body bytes. The series is there only while the pool
// runs the server, so a missing series fails here instead of reading as 0.
async function serverLifetimeBytes(
  request: Parameters<typeof metrics>[0],
): Promise<number> {
  const server = await configuredServer(request, "nntp");
  return requiredMetricValue(
    await metrics(request),
    "weaver_server_download_lifetime_bytes",
    { server_id: String(server.id) },
  );
}

// The baseline for a probe: the server was just switched on, so wait until
// the pool runs it and reports its series, then read it. No job is queued yet,
// so nothing moves between this read and the submission; the value already
// holds every byte persisted before, so only the probe's bytes can lift it.
async function runningServerLifetimeBytes(
  request: Parameters<typeof metrics>[0],
): Promise<number> {
  const server = await configuredServer(request, "nntp");
  await expect
    .poll(
      async () =>
        metricValue(await metrics(request), "weaver_server_download_lifetime_bytes", {
          server_id: String(server.id),
        }) !== undefined,
      { message: `server ${server.id} reports its lifetime bytes once the pool runs it` },
    )
    .toBe(true);
  return serverLifetimeBytes(request);
}

async function expectWeaverProbeBytes(
  request: Parameters<typeof metrics>[0],
  baseline: number,
  articles: Array<{ bytes: number }>,
) {
  const advertisedBytes = articles.reduce((total, article) => total + article.bytes, 0);
  await expect
    .poll(
      async () => (await serverLifetimeBytes(request)) - baseline,
      { timeout: 60_000, intervals: [250, 500, 1_000, 2_000] },
    )
    .toBeGreaterThanOrEqual(advertisedBytes);
}
