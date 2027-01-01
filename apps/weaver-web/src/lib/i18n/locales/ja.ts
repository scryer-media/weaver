// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextJa } from "../../../next/i18n/ja.ts";

const ja: LocaleDictionary = {
  "settings.networking": "ネットワーク",
  "settings.networkOverview": "概要",
  "settings.networkEgress": "送信",
  "settings.networkRoutes": "ルート",
  "settings.proxies": "プロキシ",

  // Navigation
  "nav.settings": "設定",
  "nav.sponsor": "スポンサー",
  // In-application upgrade
  "applicationUpgrade.title": "アプリケーションの更新",
  "applicationUpgrade.upToDate": "Weaver v{{version}} は最新です。",
  "applicationUpgrade.available": "Weaver v{{version}} が利用できます。",
  "applicationUpgrade.install": "v{{version}} をインストール",
  "applicationUpgrade.notEligible":
    "このインストールは Weaver 内から更新できません（{{reason}}）。",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "アプリ内アップデートがオフです",
  "applicationUpgrade.eligibility.managed_by_docker": "Docker で動作しています",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "Homebrew が管理しています",
  "applicationUpgrade.eligibility.windows_supervised":
    "Windows のスーパーバイザーが管理しています",
  "applicationUpgrade.eligibility.managed_by_winget": "WinGet が管理しています",
  "applicationUpgrade.eligibility.eligible": "更新できます",
  "applicationUpgrade.eligibility.unsupported_layout":
    "フォルダー構成がサポートされていません",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "フォルダーに書き込めません",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS がアプリを一時コピーから実行しています",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "アプリが読み取り専用ボリュームにあります",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "メニューバーのアイコンから起動されていません",
  "applicationUpgrade.failed": "v{{version}} への更新に失敗しました: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub は一時的に利用できません。しばらくしてから更新を再試行してください。",
  "applicationUpgrade.completed": "v{{version}} に更新しました。",
  "applicationUpgrade.phase.checking": "リリースを確認しています…",
  "applicationUpgrade.phase.downloading":
    "v{{version}} をダウンロードしています…",
  "applicationUpgrade.phase.verifying": "ダウンロードを検証しています…",
  "applicationUpgrade.phase.staging": "更新を展開しています…",
  "applicationUpgrade.phase.applying": "v{{version}} をインストールしています…",
  "applicationUpgrade.phase.awaiting_elevation":
    "インストールの許可を待っています…",
  "applicationUpgrade.phase.restarting": "Weaver を再起動しています…",
  "applicationUpgrade.phase.reboot_required":
    "更新を完了するにはこのコンピューターを再起動してください。",
  "update.newVersionAria": "GitHub で Weaver v{{version}} を新しいタブで開く",

  // System information
  "systemInfo.diagnosticsFailed": "診断パッケージを作成できませんでした。",

  // Status labels
  "status.queued": "待機中",
  "status.downloading": "ダウンロード中",
  "status.fetchingMetadata": "メタデータを取得中",
  "status.checkingFiles": "ファイルを確認中",
  "status.seeding": "シード中",
  "status.stalled": "停滞中",
  "status.propagating": "伝播中",
  "status.fetchingRepairData": "修復データを取得中",
  "status.verifying": "検証中",
  "status.repairing": "修復中",
  "status.extracting": "展開中",
  "status.postProcessing": "後処理中",
  "status.awaitingQueueScripts": "キュースクリプト待ち",
  "status.moving": "移動中",
  "status.sending": "共有へ送信中",
  "status.complete": "完了",
  "status.failed": "失敗",
  "status.paused": "一時停止",
  "status.finalizing": "最終処理中",
  "status.cancelled": "キャンセル",
  "phase.downloading": "ダウンロード中",
  "phase.repairing": "修復中",
  "phase.extracting": "展開中",
  "phase.moving": "移動中",
  "phase.sending": "共有へ送信中",

  // Actions
  "action.pause": "一時停止",
  "action.resume": "再開",
  "action.cancel": "キャンセル",
  "action.apply": "適用",
  "action.delete": "削除",
  "action.refresh": "更新",
  "action.previous": "前へ",
  "action.next": "次へ",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "これらのダウンロードは停止され、再開できません。",
  "bulk.selected": "{{count}} 件選択中",

  // Upload page
  "upload.noCategory": "カテゴリなし",
  "upload.priorityLow": "低",
  "upload.priorityNormal": "通常",
  "upload.priorityHigh": "高",
  "upload.removeFile": "ファイルを除去",
  "upload.rejected": "アップロードはサーバーに拒否されました。",
  "upload.stageExpired":
    "準備済みのアップロードの有効期限が切れました。ファイルをもう一度追加してください。",

  // Jobs page
  "jobs.egressQuotaBadge": "送信容量",
  "jobs.egressQuotaEta": "{{resetAt}} まで",
  "jobs.serverQuotaBadge": "サーバークォータ",
  "jobs.serverQuotaEta": "サーバークォータ待ち",
  "jobs.speedTestBadge": "測定中",
  "jobs.wifiBadge": "Wi-Fi なし",

  // Table headers
  "table.name": "名前",
  "table.status": "ステータス",
  "table.priority": "優先度",
  "table.progress": "進捗",
  "table.size": "サイズ",

  // Timeline
  "timeline.finalizingDownload": "ダウンロードを最終処理中",
  "timeline.totalDuration": "合計",

  // Settings page
  "settings.unlimited": "無制限",

  // History page
  "history.filterAll": "すべて",
  "table.category": "カテゴリ",
  "table.rowsPerPage": "1ページあたりの行数",

  // Servers page
  "servers.password": "パスワード",

  // Categories
  "categories.title": "カテゴリ",

  // General settings
  "settings.saving": "保存中…",

  // Metrics labels
  "metrics.downloaded": "ダウンロード済み",
  "metrics.decoded": "デコード済み",
  "metrics.committed": "コミット済み",
  "metrics.downloadSpeed": "ダウンロード速度",
  "metrics.downloadQueue": "ダウンロードキュー",
  "metrics.decodePending": "デコード待ち",
  "metrics.commitPending": "コミット待ち",
  "metrics.writeBufferedBytes": "書き込みバッファバイト数",
  "metrics.writeBufferedSegments": "書き込みバッファセグメント数",
  "metrics.segmentsDownloaded": "ダウンロード済みセグメント",
  "metrics.segmentsDecoded": "デコード済みセグメント",
  "metrics.segmentsCommitted": "コミット済みセグメント",
  "metrics.articlesNotFound": "記事未検出",
  "metrics.decodeErrors": "デコードエラー",
  "metrics.crcErrors": "CRC エラー",
  "metrics.recoveryQueue": "リカバリキュー",
  "metrics.articlesPerSec": "記事数 / 秒",
  "metrics.decodeRate": "デコードレート",
  "metrics.verifyActive": "検証中",
  "metrics.repairActive": "修復中",
  "metrics.extractActive": "展開中",
  "metrics.segmentsRetried": "リトライ済みセグメント",
  "metrics.failedPermanent": "恒久的失敗",
  "metrics.serverBodyDepth": "BODY 深度",
  "metrics.serverBodyDepthSequential": "順次",
  "metrics.serverLatencyBand.good": "良好",
  "metrics.serverLatencyBand.moderate": "普通",
  "metrics.serverLatencyBand.slow": "低速",
  "metrics.range10m": "10分",
  "metrics.range1h": "1時間",
  "metrics.range6h": "6時間",
  "metrics.range24h": "24時間",
  "metrics.range7d": "7日",
  "metrics.range30d": "30日",
  "metrics.downloadThroughputChart": "ダウンロードスループット",
  "metrics.downloadThroughputDesc":
    "保存されたダウンロード、デコード、書き込みの各カウンターから算出した 1 秒あたりのバイト流量。",
  "metrics.segmentsChart": "セグメント",
  "metrics.segmentsDesc":
    "パイプラインがセグメントをダウンロード、デコード、書き込み、再試行、失敗させている速さ。",
  "metrics.errorsChart": "エラー",
  "metrics.errorsDesc":
    "カウンターから算出した失敗率。記事の欠落、デコードの失敗、CRC の問題がわかります。",
  "metrics.downloadSpeedChart": "ダウンロード速度",
  "metrics.downloadSpeedDesc":
    "パイプラインのライブメトリクスエクスポーターが報告する、サンプリングしたままのダウンロード速度。",
  "metrics.queueDepthsChart": "キューの深さ",
  "metrics.queueDepthsDesc":
    "ダウンロード、デコード、書き込み、復旧の各段階での滞留の増え方。",
  "metrics.activeWorkersChart": "稼働中のワーカー",
  "metrics.activeWorkersDesc":
    "検証、修復、展開の各段階での現在のワーカー負荷。",
  "metrics.writeBufferChart": "書き込みバッファ",
  "metrics.writeBufferDesc":
    "ディスクへの書き込みを待っているバッファ済みのバイト数とセグメント数。",
  "metrics.throughputRatesChart": "スループット率",
  "metrics.throughputRatesDesc":
    "現在の 1 秒あたりの記事数とデコードスループットを並べて、ペースをすばやく確認できます。",

  // API Keys
  "action.save": "保存",

  // Duplicate handling
  "upload.forceDesc":
    "意味的および記事フィンガープリントの重複ポリシーを無視して送信を受理します。冪等性の競合は引き続き適用されます。",
  ...nextJa,
};

export default ja;
