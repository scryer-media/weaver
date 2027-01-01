// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextSr } from "../../../next/i18n/sr.ts";

const sr: LocaleDictionary = {
  "settings.networking": "Мрежа",
  "settings.networkOverview": "Преглед",
  "settings.networkEgress": "Излаз",
  "settings.networkRoutes": "Руте",
  "settings.proxies": "Проксији",

  // Navigation
  "nav.settings": "Подешавања",
  "nav.sponsor": "Спонзориши",
  // In-application upgrade
  "applicationUpgrade.title": "Ажурирање апликације",
  "applicationUpgrade.upToDate": "Weaver v{{version}} је ажуран.",
  "applicationUpgrade.available": "Доступан је Weaver v{{version}}.",
  "applicationUpgrade.install": "Инсталирај v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver не може да ажурира ову инсталацију из апликације ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "ажурирања у апликацији су искључена",
  "applicationUpgrade.eligibility.managed_by_docker": "ради у Docker-у",
  "applicationUpgrade.eligibility.managed_by_homebrew": "њом управља Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "њом управља Windows надзорник",
  "applicationUpgrade.eligibility.managed_by_winget": "њом управља WinGet",
  "applicationUpgrade.eligibility.eligible": "може да се ажурира",
  "applicationUpgrade.eligibility.unsupported_layout":
    "распоред њене фасцикле није подржан",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "у њену фасциклу не може да се уписује",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS покреће апликацију из привремене копије",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "апликација је на волумену само за читање",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "апликација није покренута преко иконе у траци менија",
  "applicationUpgrade.failed":
    "Ажурирање на v{{version}} није успело: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub је привремено недоступан. Покушајте ажурирање поново касније.",
  "applicationUpgrade.completed": "Ажурирано на v{{version}}.",
  "applicationUpgrade.phase.checking": "Провера издања…",
  "applicationUpgrade.phase.downloading": "Преузимање v{{version}}…",
  "applicationUpgrade.phase.verifying": "Провера преузетог…",
  "applicationUpgrade.phase.staging": "Распакивање ажурирања…",
  "applicationUpgrade.phase.applying": "Инсталирање v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Чека се дозвола за инсталирање…",
  "applicationUpgrade.phase.restarting": "Поновно покретање Weaver-а…",
  "applicationUpgrade.phase.reboot_required":
    "Поново покрените овај рачунар да бисте довршили ажурирање.",
  "update.newVersionAria":
    "Отвори Weaver v{{version}} на GitHub-у у новој картици",

  // System information
  "systemInfo.diagnosticsFailed":
    "Дијагностички пакет није могао да се направи.",

  // Status labels
  "status.queued": "У реду чекања",
  "status.downloading": "Преузимање",
  "status.fetchingMetadata": "Преузимање метаподатака",
  "status.checkingFiles": "Провера датотека",
  "status.seeding": "Донирање",
  "status.stalled": "У застоју",
  "status.propagating": "Пропагирање",
  "status.fetchingRepairData": "Преузимање података за поправку",
  "status.verifying": "Провера",
  "status.repairing": "Поправка",
  "status.extracting": "Распакивање",
  "status.postProcessing": "Накнадна обрада",
  "status.awaitingQueueScripts": "Чекање на скрипте реда",
  "status.moving": "Премештање",
  "status.sending": "Слање на дељени ресурс",
  "status.complete": "Завршено",
  "status.failed": "Неуспешно",
  "status.paused": "Паузирано",
  "status.finalizing": "Завршавање",
  "status.cancelled": "Отказано",
  "phase.downloading": "Преузимање",
  "phase.repairing": "Поправка",
  "phase.extracting": "Распакивање",
  "phase.moving": "Премештање",
  "phase.sending": "Слање на дељени ресурс",

  // Actions
  "action.pause": "Паузирај",
  "action.resume": "Настави",
  "action.cancel": "Откажи",
  "action.apply": "Примени",
  "action.delete": "Обриши",
  "action.refresh": "Освежи",
  "action.previous": "Претходно",
  "action.next": "Следеће",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Ова преузимања ће бити заустављена и не могу се наставити.",
  "bulk.selected": "Изабрано: {{count}}",

  // Upload page
  "upload.noCategory": "Без категорије",
  "upload.priorityLow": "Низак",
  "upload.priorityNormal": "Нормалан",
  "upload.priorityHigh": "Висок",
  "upload.removeFile": "Уклони датотеку",
  "upload.rejected": "Сервер је одбио отпремање.",
  "upload.stageExpired":
    "Припремљено отпремање је истекло. Додајте датотеку поново.",

  // Jobs page
  "jobs.egressQuotaBadge": "Квота излаза",
  "jobs.egressQuotaEta": "До {{resetAt}}",
  "jobs.serverQuotaBadge": "Квота сервера",
  "jobs.serverQuotaEta": "Чека се квота сервера",
  "jobs.speedTestBadge": "Тестирање",
  "jobs.wifiBadge": "Нема Wi-Fi",

  // Table headers
  "table.name": "Назив",
  "table.status": "Статус",
  "table.priority": "Приоритет",
  "table.progress": "Напредак",
  "table.size": "Величина",

  // Timeline
  "timeline.finalizingDownload": "Завршавање преузимања",
  "timeline.totalDuration": "Укупно",

  // Settings page
  "settings.unlimited": "Неограничено",

  // History page
  "history.filterAll": "Све",
  "table.category": "Категорија",
  "table.rowsPerPage": "Редова по страници",

  // Servers page
  "servers.password": "Лозинка",

  // Categories
  "categories.title": "Категорије",

  // General settings
  "settings.saving": "Чување…",

  // Metrics labels
  "metrics.downloaded": "Преузето",
  "metrics.decoded": "Декодирано",
  "metrics.committed": "Уписано",
  "metrics.downloadSpeed": "Брзина преузимања",
  "metrics.downloadQueue": "Ред преузимања",
  "metrics.decodePending": "Чека декодирање",
  "metrics.commitPending": "Чека упис",
  "metrics.writeBufferedBytes": "Бајтови у баферу уписа",
  "metrics.writeBufferedSegments": "Сегменти у баферу уписа",
  "metrics.segmentsDownloaded": "Преузети сегменти",
  "metrics.segmentsDecoded": "Декодирани сегменти",
  "metrics.segmentsCommitted": "Уписани сегменти",
  "metrics.articlesNotFound": "Чланци који нису пронађени",
  "metrics.decodeErrors": "Грешке декодирања",
  "metrics.crcErrors": "CRC грешке",
  "metrics.recoveryQueue": "Ред опоравка",
  "metrics.articlesPerSec": "Чланака / с",
  "metrics.decodeRate": "Брзина декодирања",
  "metrics.verifyActive": "Активне провере",
  "metrics.repairActive": "Активне поправке",
  "metrics.extractActive": "Активна распакивања",
  "metrics.segmentsRetried": "Поново покушани сегменти",
  "metrics.failedPermanent": "Трајно неуспешни",
  "metrics.serverBodyDepth": "BODY дубина",
  "metrics.serverBodyDepthSequential": "редом",
  "metrics.serverLatencyBand.good": "добро",
  "metrics.serverLatencyBand.moderate": "умерено",
  "metrics.serverLatencyBand.slow": "споро",
  "metrics.range10m": "10 мин",
  "metrics.range1h": "1 ч",
  "metrics.range6h": "6 ч",
  "metrics.range24h": "24 ч",
  "metrics.range7d": "7 д",
  "metrics.range30d": "30 д",
  "metrics.downloadThroughputChart": "Проток преузимања",
  "metrics.downloadThroughputDesc":
    "Проток бајтова у секунди, изведен из сачуваних бројача преузимања, декодирања и уписа.",
  "metrics.segmentsChart": "Сегменти",
  "metrics.segmentsDesc":
    "Колико брзо ланац обраде преузима, декодира, уписује, понавља и губи сегменте.",
  "metrics.errorsChart": "Грешке",
  "metrics.errorsDesc":
    "Стопе грешака изведене из бројача, које откривају празнине у чланцима, грешке декодирања и CRC проблеме.",
  "metrics.downloadSpeedChart": "Брзина преузимања",
  "metrics.downloadSpeedDesc":
    "Сирова узоркована брзина преузимања коју пријављује извозник метрика ланца обраде.",
  "metrics.queueDepthsChart": "Дубина редова",
  "metrics.queueDepthsDesc":
    "Раст заостатка у фазама преузимања, декодирања, уписа и опоравка.",
  "metrics.activeWorkersChart": "Активни радници",
  "metrics.activeWorkersDesc":
    "Тренутно оптерећење радника у фазама провере, поправке и распакивања.",
  "metrics.writeBufferChart": "Бафер уписа",
  "metrics.writeBufferDesc":
    "Бајтови и број сегмената у баферу који чекају упис на диск.",
  "metrics.throughputRatesChart": "Стопе протока",
  "metrics.throughputRatesDesc":
    "Тренутни број чланака у секунди поред протока декодирања, за брзу проверу темпа.",

  // API Keys
  "action.save": "Сачувај",

  // Duplicate handling
  "upload.forceDesc":
    "Прихвати ово слање упркос правилима о дупликатима по значењу и по отиску чланака. Сукоби идемпотентности и даље важе.",
  ...nextSr,
};

export default sr;
