// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextZhHk } from "../../../next/i18n/zh_HK.ts";

const zhHk: LocaleDictionary = {
  "settings.networking": "網絡",
  "settings.networkOverview": "概覽",
  "settings.networkEgress": "出口",
  "settings.networkRoutes": "路由",
  "settings.proxies": "代理",

  // Navigation
  "nav.settings": "設定",
  "nav.sponsor": "贊助",
  // In-application upgrade
  "applicationUpgrade.title": "應用程式更新",
  "applicationUpgrade.upToDate": "Weaver v{{version}} 已是最新版本。",
  "applicationUpgrade.available": "有新版本 Weaver v{{version}} 可供使用。",
  "applicationUpgrade.install": "安裝 v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver 無法在應用程式內更新此安裝（{{reason}}）。",
  "applicationUpgrade.eligibility.disabled_by_operator": "應用程式內更新已關閉",
  "applicationUpgrade.eligibility.managed_by_docker": "它在 Docker 中執行",
  "applicationUpgrade.eligibility.managed_by_homebrew": "由 Homebrew 管理",
  "applicationUpgrade.eligibility.windows_supervised":
    "由 Windows 監管程式管理",
  "applicationUpgrade.eligibility.managed_by_winget": "由 WinGet 管理",
  "applicationUpgrade.eligibility.eligible": "可以更新",
  "applicationUpgrade.eligibility.unsupported_layout": "不支援其資料夾配置",
  "applicationUpgrade.eligibility.install_dir_not_writable": "其資料夾無法寫入",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS 正從暫存副本執行此應用程式",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "應用程式位於唯讀磁碟區",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "應用程式不是從選單列圖示啟動",
  "applicationUpgrade.failed": "更新至 v{{version}} 失敗：{{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub 暫時無法使用。請稍後再嘗試升級。",
  "applicationUpgrade.completed": "已更新至 v{{version}}。",
  "applicationUpgrade.phase.checking": "正在檢查版本…",
  "applicationUpgrade.phase.downloading": "正在下載 v{{version}}…",
  "applicationUpgrade.phase.verifying": "正在驗證下載內容…",
  "applicationUpgrade.phase.staging": "正在解壓更新…",
  "applicationUpgrade.phase.applying": "正在安裝 v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation": "正在等待安裝權限…",
  "applicationUpgrade.phase.restarting": "正在重新啟動 Weaver…",
  "applicationUpgrade.phase.reboot_required": "請重新啟動此電腦以完成更新。",
  "update.newVersionAria": "在新分頁中開啟 GitHub 上的 Weaver v{{version}}",

  // System information
  "systemInfo.diagnosticsFailed": "無法建立診斷套件。",

  // Status labels
  "status.queued": "排隊中",
  "status.downloading": "下載中",
  "status.fetchingMetadata": "正在取得中繼資料",
  "status.checkingFiles": "正在檢查檔案",
  "status.seeding": "做種中",
  "status.stalled": "停滯",
  "status.propagating": "等待傳播",
  "status.fetchingRepairData": "正在取得修復資料",
  "status.verifying": "校驗中",
  "status.repairing": "修復中",
  "status.extracting": "解壓中",
  "status.postProcessing": "後處理中",
  "status.awaitingQueueScripts": "正在等待隊列腳本",
  "status.moving": "移動中",
  "status.sending": "正在傳送到共用",
  "status.complete": "已完成",
  "status.failed": "失敗",
  "status.paused": "已暫停",
  "status.finalizing": "收尾中",
  "status.cancelled": "已取消",
  "phase.downloading": "下載中",
  "phase.repairing": "修復中",
  "phase.extracting": "解壓中",
  "phase.moving": "移動中",
  "phase.sending": "正在傳送到共用",

  // Actions
  "action.pause": "暫停",
  "action.resume": "繼續",
  "action.cancel": "取消",
  "action.apply": "套用",
  "action.delete": "刪除",
  "action.refresh": "重新整理",
  "action.previous": "上一頁",
  "action.next": "下一頁",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage": "這些下載會被停止，且無法繼續。",
  "bulk.selected": "已選取 {{count}} 個",

  // Upload page
  "upload.noCategory": "沒有分類",
  "upload.priorityLow": "低",
  "upload.priorityNormal": "正常",
  "upload.priorityHigh": "高",
  "upload.removeFile": "移除檔案",
  "upload.rejected": "伺服器拒絕了上載。",
  "upload.stageExpired": "暫存的上載已過期。請重新加入檔案。",

  // Jobs page
  "jobs.egressQuotaBadge": "出口配額",
  "jobs.egressQuotaEta": "直至 {{resetAt}}",
  "jobs.serverQuotaBadge": "伺服器配額",
  "jobs.serverQuotaEta": "正在等待伺服器配額",
  "jobs.speedTestBadge": "測試中",
  "jobs.wifiBadge": "沒有 Wi-Fi",

  // Table headers
  "table.name": "名稱",
  "table.status": "狀態",
  "table.priority": "優先級",
  "table.progress": "進度",
  "table.size": "大小",

  // Timeline
  "timeline.finalizingDownload": "下載收尾中",
  "timeline.totalDuration": "總計",

  // Settings page
  "settings.unlimited": "無限制",

  // History page
  "history.filterAll": "全部",
  "table.category": "分類",
  "table.rowsPerPage": "每頁行數",

  // Servers page
  "servers.password": "密碼",

  // Categories
  "categories.title": "分類",

  // General settings
  "settings.saving": "儲存中…",

  // Metrics labels
  "metrics.downloaded": "已下載",
  "metrics.decoded": "已解碼",
  "metrics.committed": "已寫入",
  "metrics.downloadSpeed": "下載速度",
  "metrics.downloadQueue": "下載隊列",
  "metrics.decodePending": "待解碼",
  "metrics.commitPending": "待寫入",
  "metrics.writeBufferedBytes": "寫入緩衝位元組",
  "metrics.writeBufferedSegments": "寫入緩衝分段",
  "metrics.segmentsDownloaded": "已下載分段",
  "metrics.segmentsDecoded": "已解碼分段",
  "metrics.segmentsCommitted": "已寫入分段",
  "metrics.articlesNotFound": "找不到的文章",
  "metrics.decodeErrors": "解碼錯誤",
  "metrics.crcErrors": "CRC 錯誤",
  "metrics.recoveryQueue": "修復隊列",
  "metrics.articlesPerSec": "文章 / 秒",
  "metrics.decodeRate": "解碼速率",
  "metrics.verifyActive": "進行中的校驗",
  "metrics.repairActive": "進行中的修復",
  "metrics.extractActive": "進行中的解壓",
  "metrics.segmentsRetried": "已重試分段",
  "metrics.failedPermanent": "永久失敗",
  "metrics.serverBodyDepth": "BODY 深度",
  "metrics.serverBodyDepthSequential": "順序",
  "metrics.serverLatencyBand.good": "良好",
  "metrics.serverLatencyBand.moderate": "一般",
  "metrics.serverLatencyBand.slow": "緩慢",
  "metrics.range10m": "10 分鐘",
  "metrics.range1h": "1 小時",
  "metrics.range6h": "6 小時",
  "metrics.range24h": "24 小時",
  "metrics.range7d": "7 日",
  "metrics.range30d": "30 日",
  "metrics.downloadThroughputChart": "下載吞吐量",
  "metrics.downloadThroughputDesc":
    "根據已儲存的下載、解碼及寫入計數器推算的每秒位元組流量。",
  "metrics.segmentsChart": "分段",
  "metrics.segmentsDesc": "處理流程下載、解碼、寫入、重試及失敗分段的速度。",
  "metrics.errorsChart": "錯誤",
  "metrics.errorsDesc":
    "由計數器推算的失敗率，可顯示文章缺失、解碼失敗及 CRC 問題。",
  "metrics.downloadSpeedChart": "下載速度",
  "metrics.downloadSpeedDesc": "即時處理流程指標匯出器回報的原始下載速度取樣。",
  "metrics.queueDepthsChart": "隊列深度",
  "metrics.queueDepthsDesc": "下載、解碼、寫入及修復各階段的積壓增長。",
  "metrics.activeWorkersChart": "進行中的工作執行緒",
  "metrics.activeWorkersDesc": "校驗、修復及解壓各階段的即時工作執行緒負荷。",
  "metrics.writeBufferChart": "寫入緩衝",
  "metrics.writeBufferDesc": "等待寫入磁碟的緩衝位元組及緩衝分段數量。",
  "metrics.throughputRatesChart": "吞吐速率",
  "metrics.throughputRatesDesc":
    "目前每秒文章數與解碼吞吐量並列，方便快速檢查節奏。",

  // API Keys
  "action.save": "儲存",

  // Duplicate handling
  "upload.forceDesc":
    "不理會語義及文章指紋的重複政策，接受此提交。冪等衝突仍然適用。",
  ...nextZhHk,
};

export default zhHk;
