// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextRu } from "../../../next/i18n/ru.ts";

const ru: LocaleDictionary = {
  "settings.networking": "Сеть",
  "settings.networkOverview": "Обзор",
  "settings.networkEgress": "Выходы",
  "settings.networkRoutes": "Маршруты",
  "settings.proxies": "Прокси",

  // Navigation
  "nav.settings": "Настройки",
  "nav.sponsor": "Поддержать",
  // In-application upgrade
  "applicationUpgrade.title": "Обновление приложения",
  "applicationUpgrade.upToDate": "Weaver v{{version}} — последняя версия.",
  "applicationUpgrade.available": "Доступна версия Weaver v{{version}}.",
  "applicationUpgrade.install": "Установить v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver не может обновить эту установку из приложения ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "обновления в приложении отключены",
  "applicationUpgrade.eligibility.managed_by_docker": "она работает в Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew": "ею управляет Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "ею управляет диспетчер Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "ею управляет WinGet",
  "applicationUpgrade.eligibility.eligible": "её можно обновить",
  "applicationUpgrade.eligibility.unsupported_layout":
    "структура её папки не поддерживается",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "её папка недоступна для записи",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS запускает приложение из временной копии",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "приложение находится на томе только для чтения",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "приложение запущено не через значок в строке меню",
  "applicationUpgrade.failed": "Не удалось обновить до v{{version}}: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub временно недоступен. Попробуйте обновить позже.",
  "applicationUpgrade.completed": "Обновлено до v{{version}}.",
  "applicationUpgrade.phase.checking": "Проверка выпуска…",
  "applicationUpgrade.phase.downloading": "Скачивание v{{version}}…",
  "applicationUpgrade.phase.verifying": "Проверка скачанного…",
  "applicationUpgrade.phase.staging": "Распаковка обновления…",
  "applicationUpgrade.phase.applying": "Установка v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Ожидание разрешения на установку…",
  "applicationUpgrade.phase.restarting": "Перезапуск Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Перезагрузите компьютер, чтобы завершить обновление.",
  "update.newVersionAria":
    "Открыть Weaver v{{version}} на GitHub в новой вкладке",

  // System information
  "systemInfo.diagnosticsFailed": "Не удалось создать пакет диагностики.",

  // Status labels
  "status.queued": "В очереди",
  "status.downloading": "Загрузка",
  "status.fetchingMetadata": "Получение метаданных",
  "status.checkingFiles": "Проверка файлов",
  "status.seeding": "Раздача",
  "status.stalled": "Застряло",
  "status.propagating": "Распространение",
  "status.fetchingRepairData": "Получение данных для восстановления",
  "status.verifying": "Проверка",
  "status.repairing": "Восстановление",
  "status.extracting": "Распаковка",
  "status.postProcessing": "Постобработка",
  "status.awaitingQueueScripts": "Ожидание скриптов очереди",
  "status.moving": "Перемещение",
  "status.sending": "Отправка на ресурс",
  "status.complete": "Завершено",
  "status.failed": "Ошибка",
  "status.paused": "Приостановлено",
  "status.finalizing": "Завершение",
  "status.cancelled": "Отменено",
  "phase.downloading": "Загрузка",
  "phase.repairing": "Восстановление",
  "phase.extracting": "Распаковка",
  "phase.moving": "Перемещение",
  "phase.sending": "Отправка на ресурс",

  // Actions
  "action.pause": "Приостановить",
  "action.resume": "Возобновить",
  "action.cancel": "Отмена",
  "action.apply": "Применить",
  "action.delete": "Удалить",
  "action.refresh": "Обновить",
  "action.previous": "Назад",
  "action.next": "Далее",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Эти загрузки будут остановлены, и их нельзя будет возобновить.",
  "bulk.selected": "Выбрано: {{count}}",

  // Upload page
  "upload.noCategory": "Без категории",
  "upload.priorityLow": "Низкий",
  "upload.priorityNormal": "Обычный",
  "upload.priorityHigh": "Высокий",
  "upload.removeFile": "Удалить файл",
  "upload.rejected": "Сервер отклонил отправленный файл.",
  "upload.stageExpired":
    "Срок хранения отправленного файла истёк. Добавьте файл заново.",

  // Jobs page
  "jobs.egressQuotaBadge": "Квота выхода",
  "jobs.egressQuotaEta": "До {{resetAt}}",
  "jobs.serverQuotaBadge": "Квота сервера",
  "jobs.serverQuotaEta": "Ожидание квоты сервера",
  "jobs.speedTestBadge": "Тест",
  "jobs.wifiBadge": "Нет Wi-Fi",

  // Table headers
  "table.name": "Имя",
  "table.status": "Состояние",
  "table.priority": "Приоритет",
  "table.progress": "Ход",
  "table.size": "Размер",

  // Timeline
  "timeline.finalizingDownload": "Завершение загрузки",
  "timeline.totalDuration": "Всего",

  // Settings page
  "settings.unlimited": "Без ограничения",

  // History page
  "history.filterAll": "Все",
  "table.category": "Категория",
  "table.rowsPerPage": "Строк на странице",

  // Servers page
  "servers.password": "Пароль",

  // Categories
  "categories.title": "Категории",

  // General settings
  "settings.saving": "Сохранение…",

  // Metrics labels
  "metrics.downloaded": "Загружено",
  "metrics.decoded": "Декодировано",
  "metrics.committed": "Записано",
  "metrics.downloadSpeed": "Скорость загрузки",
  "metrics.downloadQueue": "Очередь загрузки",
  "metrics.decodePending": "Ожидает декодирования",
  "metrics.commitPending": "Ожидает записи",
  "metrics.writeBufferedBytes": "Байт в буфере записи",
  "metrics.writeBufferedSegments": "Сегментов в буфере записи",
  "metrics.segmentsDownloaded": "Загружено сегментов",
  "metrics.segmentsDecoded": "Декодировано сегментов",
  "metrics.segmentsCommitted": "Записано сегментов",
  "metrics.articlesNotFound": "Статей не найдено",
  "metrics.decodeErrors": "Ошибки декодирования",
  "metrics.crcErrors": "Ошибки CRC",
  "metrics.recoveryQueue": "Очередь восстановления",
  "metrics.articlesPerSec": "Статей/с",
  "metrics.decodeRate": "Скорость декодирования",
  "metrics.verifyActive": "Активных проверок",
  "metrics.repairActive": "Активных восстановлений",
  "metrics.extractActive": "Активных распаковок",
  "metrics.segmentsRetried": "Повторов сегментов",
  "metrics.failedPermanent": "Окончательных ошибок",
  "metrics.serverBodyDepth": "Глубина BODY",
  "metrics.serverBodyDepthSequential": "посл.",
  "metrics.serverLatencyBand.good": "хорошая",
  "metrics.serverLatencyBand.moderate": "средняя",
  "metrics.serverLatencyBand.slow": "медленная",
  "metrics.range10m": "10 мин",
  "metrics.range1h": "1 ч",
  "metrics.range6h": "6 ч",
  "metrics.range24h": "24 ч",
  "metrics.range7d": "7 дн.",
  "metrics.range30d": "30 дн.",
  "metrics.downloadThroughputChart": "Пропускная способность загрузки",
  "metrics.downloadThroughputDesc":
    "Посекундный поток байтов, вычисленный по сохранённым счётчикам загрузки, декодирования и записи.",
  "metrics.segmentsChart": "Сегменты",
  "metrics.segmentsDesc":
    "Как быстро конвейер загружает, декодирует, записывает, повторяет и теряет сегменты.",
  "metrics.errorsChart": "Ошибки",
  "metrics.errorsDesc":
    "Частота сбоев по счётчикам: пропуски статей, ошибки декодирования и проблемы CRC.",
  "metrics.downloadSpeedChart": "Скорость загрузки",
  "metrics.downloadSpeedDesc":
    "Исходная измеренная скорость загрузки по данным экспортёра метрик конвейера.",
  "metrics.queueDepthsChart": "Глубина очередей",
  "metrics.queueDepthsDesc":
    "Рост очередей на этапах загрузки, декодирования, записи и восстановления.",
  "metrics.activeWorkersChart": "Активные обработчики",
  "metrics.activeWorkersDesc":
    "Текущая нагрузка обработчиков на этапах проверки, восстановления и распаковки.",
  "metrics.writeBufferChart": "Буфер записи",
  "metrics.writeBufferDesc":
    "Байты и сегменты в буфере, ожидающие записи на диск.",
  "metrics.throughputRatesChart": "Скорость обработки",
  "metrics.throughputRatesDesc":
    "Текущее число статей в секунду рядом со скоростью декодирования для быстрой оценки темпа.",

  // API Keys
  "action.save": "Сохранить",

  // Duplicate handling
  "upload.forceDesc":
    "Принять это задание вопреки правилам дубликатов по смыслу и по отпечаткам статей. Конфликты идемпотентности всё равно учитываются.",
  ...nextRu,
};

export default ru;
