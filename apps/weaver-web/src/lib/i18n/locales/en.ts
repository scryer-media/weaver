// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextEn } from "../../../next/i18n/en.ts";

const en: LocaleDictionary = {
  "settings.networking": "Networking",
  "settings.networkOverview": "Overview",
  "settings.networkEgress": "Egress",
  "settings.networkRoutes": "Routes",
  "settings.proxies": "Proxies",

  // Navigation
  "nav.settings": "Settings",
  "nav.sponsor": "Sponsor",
  // In-application upgrade
  "applicationUpgrade.title": "Application update",
  "applicationUpgrade.upToDate": "Weaver v{{version}} is up to date.",
  "applicationUpgrade.available": "Weaver v{{version}} is available.",
  "applicationUpgrade.install": "Install v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver cannot update this installation in-app ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "in-app updates are switched off",
  "applicationUpgrade.eligibility.managed_by_docker": "it runs in Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "it is managed by Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "a Windows supervisor manages it",
  "applicationUpgrade.eligibility.managed_by_winget": "it is managed by WinGet",
  "applicationUpgrade.eligibility.eligible": "it can be updated",
  "applicationUpgrade.eligibility.unsupported_layout":
    "its folder layout is not supported",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "its folder is not writable",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS runs the app from a temporary copy",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "the app is on a read-only volume",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "the app was not started from its menu bar icon",
  "applicationUpgrade.failed": "The update to v{{version}} failed: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub is temporarily unavailable. Please try upgrading again later.",
  "applicationUpgrade.completed": "Updated to v{{version}}.",
  "applicationUpgrade.phase.checking": "Checking the release…",
  "applicationUpgrade.phase.downloading": "Downloading v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verifying the download…",
  "applicationUpgrade.phase.staging": "Unpacking the update…",
  "applicationUpgrade.phase.applying": "Installing v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Waiting for permission to install…",
  "applicationUpgrade.phase.restarting": "Restarting Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Restart this computer to finish updating.",
  "update.newVersionAria": "Open Weaver v{{version}} on GitHub in a new tab",

  // System information
  "systemInfo.diagnosticsFailed":
    "The diagnostics package could not be created.",

  // Status labels
  "status.queued": "Queued",
  "status.downloading": "Downloading",
  "status.fetchingMetadata": "Fetching metadata",
  "status.checkingFiles": "Checking files",
  "status.seeding": "Seeding",
  "status.stalled": "Stalled",
  "status.propagating": "Propagating",
  "status.fetchingRepairData": "Fetching repair data",
  "status.verifying": "Verifying",
  "status.repairing": "Repairing",
  "status.extracting": "Extracting",
  "status.postProcessing": "Post-processing",
  "status.awaitingQueueScripts": "Waiting for queue scripts",
  "status.moving": "Moving",
  "status.sending": "Sending to share",
  "status.complete": "Complete",
  "status.failed": "Failed",
  "status.paused": "Paused",
  "status.finalizing": "Finalizing",
  "status.cancelled": "Cancelled",
  "phase.downloading": "Downloading",
  "phase.repairing": "Repairing",
  "phase.extracting": "Extracting",
  "phase.moving": "Moving",
  "phase.sending": "Sending to share",

  // Actions
  "action.pause": "Pause",
  "action.resume": "Resume",
  "action.cancel": "Cancel",
  "action.apply": "Apply",
  "action.delete": "Delete",
  "action.refresh": "Refresh",
  "action.previous": "Previous",
  "action.next": "Next",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "These downloads will be stopped and cannot be resumed.",
  "bulk.selected": "{{count}} selected",

  // Upload page
  "upload.noCategory": "No category",
  "upload.priorityLow": "Low",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "High",
  "upload.removeFile": "Remove File",
  "upload.rejected": "Upload was rejected by the server.",
  "upload.stageExpired": "Staged upload expired. Re-add the file.",

  // Jobs page
  "jobs.egressQuotaBadge": "Egress quota",
  "jobs.egressQuotaEta": "Until {{resetAt}}",
  "jobs.serverQuotaBadge": "Server Quota",
  "jobs.serverQuotaEta": "Waiting for server quota",
  "jobs.speedTestBadge": "Testing",
  "jobs.wifiBadge": "No Wi-Fi",

  // Table headers
  "table.name": "Name",
  "table.status": "Status",
  "table.priority": "Priority",
  "table.progress": "Progress",
  "table.size": "Size",

  // Timeline
  "timeline.finalizingDownload": "Finalizing Download",
  "timeline.totalDuration": "Total",

  // Settings page
  "settings.unlimited": "Unlimited",

  // History page
  "history.filterAll": "All",
  "table.category": "Category",
  "table.rowsPerPage": "Rows per page",

  // Servers page
  "servers.password": "Password",

  // Categories
  "categories.title": "Categories",

  // General settings
  "settings.saving": "Saving…",

  // Metrics labels
  "metrics.downloaded": "Downloaded",
  "metrics.decoded": "Decoded",
  "metrics.committed": "Committed",
  "metrics.downloadSpeed": "Download Speed",
  "metrics.downloadQueue": "Download Queue",
  "metrics.decodePending": "Decode Pending",
  "metrics.commitPending": "Commit Pending",
  "metrics.writeBufferedBytes": "Write Buffered Bytes",
  "metrics.writeBufferedSegments": "Write Buffered Segments",
  "metrics.segmentsDownloaded": "Segments Downloaded",
  "metrics.segmentsDecoded": "Segments Decoded",
  "metrics.segmentsCommitted": "Segments Committed",
  "metrics.articlesNotFound": "Articles Not Found",
  "metrics.decodeErrors": "Decode Errors",
  "metrics.crcErrors": "CRC Errors",
  "metrics.recoveryQueue": "Recovery Queue",
  "metrics.articlesPerSec": "Articles / Sec",
  "metrics.decodeRate": "Decode Rate",
  "metrics.verifyActive": "Verify Active",
  "metrics.repairActive": "Repair Active",
  "metrics.extractActive": "Extract Active",
  "metrics.segmentsRetried": "Segments Retried",
  "metrics.failedPermanent": "Failed Permanent",
  "metrics.serverBodyDepth": "BODY depth",
  "metrics.serverBodyDepthSequential": "seq",
  "metrics.serverLatencyBand.good": "good",
  "metrics.serverLatencyBand.moderate": "moderate",
  "metrics.serverLatencyBand.slow": "slow",
  "metrics.range10m": "10m",
  "metrics.range1h": "1h",
  "metrics.range6h": "6h",
  "metrics.range24h": "24h",
  "metrics.range7d": "7d",
  "metrics.range30d": "30d",
  "metrics.downloadThroughputChart": "Download Throughput",
  "metrics.downloadThroughputDesc":
    "Per-second byte flow derived from stored download, decode, and commit counters.",
  "metrics.segmentsChart": "Segments",
  "metrics.segmentsDesc":
    "How quickly the pipeline is downloading, decoding, committing, retrying, and failing segments.",
  "metrics.errorsChart": "Errors",
  "metrics.errorsDesc":
    "Counter-derived failure rates that reveal article gaps, decode failures, and CRC trouble.",
  "metrics.downloadSpeedChart": "Download Speed",
  "metrics.downloadSpeedDesc":
    "Raw sampled download speed as reported by the live pipeline metrics exporter.",
  "metrics.queueDepthsChart": "Queue Depths",
  "metrics.queueDepthsDesc":
    "Backlog growth across download, decode, commit, and recovery stages.",
  "metrics.activeWorkersChart": "Active Workers",
  "metrics.activeWorkersDesc":
    "Live worker pressure across verify, repair, and extraction stages.",
  "metrics.writeBufferChart": "Write Buffer",
  "metrics.writeBufferDesc":
    "Buffered bytes and buffered segment counts waiting to hit disk.",
  "metrics.throughputRatesChart": "Throughput Rates",
  "metrics.throughputRatesDesc":
    "Current articles per second beside decode throughput for quick pacing checks.",

  // API Keys
  "action.save": "Save",

  // Duplicate handling
  "upload.forceDesc":
    "Accept this submission despite semantic and article-fingerprint duplicate policy. Idempotency conflicts still apply.",
  ...nextEn,
};

export default en;
