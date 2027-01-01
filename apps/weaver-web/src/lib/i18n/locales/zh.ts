// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextZh } from "../../../next/i18n/zh.ts";

const zh: LocaleDictionary = {
  "settings.networking": "网络",
  "settings.networkOverview": "概览",
  "settings.networkEgress": "出口",
  "settings.networkRoutes": "路由",
  "settings.proxies": "代理",

  // Navigation
  "nav.settings": "设置",
  "nav.sponsor": "赞助",
  // In-application upgrade
  "applicationUpgrade.title": "应用更新",
  "applicationUpgrade.upToDate": "Weaver v{{version}} 已是最新版本。",
  "applicationUpgrade.available": "Weaver v{{version}} 可用。",
  "applicationUpgrade.install": "安装 v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver 无法在应用内更新此安装（{{reason}}）。",
  "applicationUpgrade.eligibility.disabled_by_operator": "应用内更新已关闭",
  "applicationUpgrade.eligibility.managed_by_docker": "它在 Docker 中运行",
  "applicationUpgrade.eligibility.managed_by_homebrew": "由 Homebrew 管理",
  "applicationUpgrade.eligibility.windows_supervised":
    "由 Windows 监管程序管理",
  "applicationUpgrade.eligibility.managed_by_winget": "由 WinGet 管理",
  "applicationUpgrade.eligibility.eligible": "可以更新",
  "applicationUpgrade.eligibility.unsupported_layout": "不支持其文件夹布局",
  "applicationUpgrade.eligibility.install_dir_not_writable": "其文件夹不可写",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS 正在从临时副本运行该应用",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "应用位于只读卷上",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "应用不是从菜单栏图标启动的",
  "applicationUpgrade.failed": "更新到 v{{version}} 失败：{{error}}",
  "applicationUpgrade.githubUnavailable": "GitHub 暂时不可用。请稍后重试更新。",
  "applicationUpgrade.completed": "已更新到 v{{version}}。",
  "applicationUpgrade.phase.checking": "正在检查版本…",
  "applicationUpgrade.phase.downloading": "正在下载 v{{version}}…",
  "applicationUpgrade.phase.verifying": "正在校验下载内容…",
  "applicationUpgrade.phase.staging": "正在解包更新…",
  "applicationUpgrade.phase.applying": "正在安装 v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation": "正在等待安装授权…",
  "applicationUpgrade.phase.restarting": "正在重启 Weaver…",
  "applicationUpgrade.phase.reboot_required": "请重启这台计算机以完成更新。",
  "update.newVersionAria": "在新标签页中打开 GitHub 上的 Weaver v{{version}}",

  // System information
  "systemInfo.diagnosticsFailed": "无法创建诊断包。",

  // Status labels
  "status.queued": "排队中",
  "status.downloading": "下载中",
  "status.fetchingMetadata": "正在获取元数据",
  "status.checkingFiles": "正在检查文件",
  "status.seeding": "做种中",
  "status.stalled": "停滞",
  "status.propagating": "正在传播",
  "status.fetchingRepairData": "正在获取修复数据",
  "status.verifying": "校验中",
  "status.repairing": "修复中",
  "status.extracting": "解压中",
  "status.postProcessing": "后处理中",
  "status.awaitingQueueScripts": "等待队列脚本",
  "status.moving": "移动中",
  "status.sending": "正在发送到共享",
  "status.complete": "已完成",
  "status.failed": "失败",
  "status.paused": "已暂停",
  "status.finalizing": "正在收尾",
  "status.cancelled": "已取消",
  "phase.downloading": "下载中",
  "phase.repairing": "修复中",
  "phase.extracting": "解压中",
  "phase.moving": "移动中",
  "phase.sending": "正在发送到共享",

  // Actions
  "action.pause": "暂停",
  "action.resume": "恢复",
  "action.cancel": "取消",
  "action.apply": "应用",
  "action.delete": "删除",
  "action.refresh": "刷新",
  "action.previous": "上一页",
  "action.next": "下一页",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage": "这些下载将被停止且无法恢复。",
  "bulk.selected": "已选 {{count}} 项",

  // Upload page
  "upload.noCategory": "无分类",
  "upload.priorityLow": "低",
  "upload.priorityNormal": "普通",
  "upload.priorityHigh": "高",
  "upload.removeFile": "移除文件",
  "upload.rejected": "上传被服务器拒绝。",
  "upload.stageExpired": "暂存的上传已过期。请重新添加文件。",

  // Jobs page
  "jobs.egressQuotaBadge": "出口配额",
  "jobs.egressQuotaEta": "直到 {{resetAt}}",
  "jobs.serverQuotaBadge": "服务器配额",
  "jobs.serverQuotaEta": "等待服务器配额",
  "jobs.speedTestBadge": "测速中",
  "jobs.wifiBadge": "无 Wi-Fi",

  // Table headers
  "table.name": "名称",
  "table.status": "状态",
  "table.priority": "优先级",
  "table.progress": "进度",
  "table.size": "大小",

  // Timeline
  "timeline.finalizingDownload": "正在完成下载收尾",
  "timeline.totalDuration": "总计",

  // Settings page
  "settings.unlimited": "无限制",

  // History page
  "history.filterAll": "全部",
  "table.category": "分类",
  "table.rowsPerPage": "每页行数",

  // Servers page
  "servers.password": "密码",

  // Categories
  "categories.title": "分类",

  // General settings
  "settings.saving": "保存中…",

  // Metrics labels
  "metrics.downloaded": "已下载",
  "metrics.decoded": "已解码",
  "metrics.committed": "已提交",
  "metrics.downloadSpeed": "下载速度",
  "metrics.downloadQueue": "下载队列",
  "metrics.decodePending": "待解码",
  "metrics.commitPending": "待提交",
  "metrics.writeBufferedBytes": "写缓冲字节",
  "metrics.writeBufferedSegments": "写缓冲分段",
  "metrics.segmentsDownloaded": "已下载分段",
  "metrics.segmentsDecoded": "已解码分段",
  "metrics.segmentsCommitted": "已提交分段",
  "metrics.articlesNotFound": "未找到文章",
  "metrics.decodeErrors": "解码错误",
  "metrics.crcErrors": "CRC 错误",
  "metrics.recoveryQueue": "恢复队列",
  "metrics.articlesPerSec": "文章/秒",
  "metrics.decodeRate": "解码速率",
  "metrics.verifyActive": "校验中",
  "metrics.repairActive": "修复中",
  "metrics.extractActive": "解压中",
  "metrics.segmentsRetried": "已重试分段",
  "metrics.failedPermanent": "永久失败",
  "metrics.serverBodyDepth": "BODY 深度",
  "metrics.serverBodyDepthSequential": "顺序",
  "metrics.serverLatencyBand.good": "良好",
  "metrics.serverLatencyBand.moderate": "一般",
  "metrics.serverLatencyBand.slow": "缓慢",
  "metrics.range10m": "10 分钟",
  "metrics.range1h": "1 小时",
  "metrics.range6h": "6 小时",
  "metrics.range24h": "24 小时",
  "metrics.range7d": "7 天",
  "metrics.range30d": "30 天",
  "metrics.downloadThroughputChart": "下载吞吐量",
  "metrics.downloadThroughputDesc":
    "根据已保存的下载、解码和写入计数器得出的每秒字节流量。",
  "metrics.segmentsChart": "分段",
  "metrics.segmentsDesc": "管道下载、解码、写入、重试和放弃分段的速度。",
  "metrics.errorsChart": "错误",
  "metrics.errorsDesc":
    "由计数器得出的失败率，可反映文章缺失、解码失败和 CRC 问题。",
  "metrics.downloadSpeedChart": "下载速度",
  "metrics.downloadSpeedDesc": "管道实时指标导出器报告的原始下载速度采样。",
  "metrics.queueDepthsChart": "队列深度",
  "metrics.queueDepthsDesc": "下载、解码、写入和恢复各阶段的积压增长情况。",
  "metrics.activeWorkersChart": "活动工作线程",
  "metrics.activeWorkersDesc": "校验、修复和解压各阶段当前的工作线程负载。",
  "metrics.writeBufferChart": "写入缓冲区",
  "metrics.writeBufferDesc": "等待写入磁盘的缓冲字节数和缓冲分段数。",
  "metrics.throughputRatesChart": "吞吐速率",
  "metrics.throughputRatesDesc":
    "当前每秒文章数与解码吞吐量并列显示，便于快速查看进度。",

  // API Keys
  "action.save": "保存",

  // Duplicate handling
  "upload.forceDesc":
    "即使语义和文章指纹重复策略匹配，也接受此提交。幂等性冲突仍然有效。",
  ...nextZh,
};

export default zh;
