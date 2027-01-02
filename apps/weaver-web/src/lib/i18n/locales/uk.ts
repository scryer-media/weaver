// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextUk } from "../../../next/i18n/uk.ts";

const uk: LocaleDictionary = {
  "settings.networking": "Мережа",
  "settings.networkOverview": "Огляд",
  "settings.networkEgress": "Вихідний трафік",
  "settings.networkRoutes": "Маршрути",
  "settings.proxies": "Проксі",

  // Navigation
  "nav.settings": "Налаштування",
  "nav.sponsor": "Підтримати",
  // In-application upgrade
  "applicationUpgrade.title": "Оновлення застосунку",
  "applicationUpgrade.upToDate": "Weaver v{{version}} — актуальна версія.",
  "applicationUpgrade.available": "Доступна версія Weaver v{{version}}.",
  "applicationUpgrade.install": "Встановити v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver не може оновити цю інсталяцію із застосунку ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "оновлення в застосунку вимкнено",
  "applicationUpgrade.eligibility.managed_by_docker": "воно працює в Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew": "ним керує Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "ним керує диспетчер Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "ним керує WinGet",
  "applicationUpgrade.eligibility.eligible": "його можна оновити",
  "applicationUpgrade.eligibility.unsupported_layout":
    "структура його теки не підтримується",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "його тека недоступна для запису",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS запускає застосунок із тимчасової копії",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "застосунок розташований на томі лише для читання",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "застосунок запущено не через значок у рядку меню",
  "applicationUpgrade.failed": "Не вдалося оновити до v{{version}}: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub тимчасово недоступний. Спробуйте оновити пізніше.",
  "applicationUpgrade.completed": "Оновлено до v{{version}}.",
  "applicationUpgrade.phase.checking": "Перевірка релізу…",
  "applicationUpgrade.phase.downloading": "Завантаження v{{version}}…",
  "applicationUpgrade.phase.verifying": "Перевірка завантаженого…",
  "applicationUpgrade.phase.staging": "Розпакування оновлення…",
  "applicationUpgrade.phase.applying": "Встановлення v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Очікування дозволу на встановлення…",
  "applicationUpgrade.phase.restarting": "Перезапуск Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Перезапустіть цей комп'ютер, щоб завершити оновлення.",
  "update.newVersionAria":
    "Відкрити Weaver v{{version}} на GitHub у новій вкладці",

  // System information
  "systemInfo.diagnosticsFailed": "Не вдалося створити пакет діагностики.",

  // Status labels
  "status.queued": "У черзі",
  "status.downloading": "Завантаження",
  "status.fetchingMetadata": "Отримання метаданих",
  "status.checkingFiles": "Перевірка файлів",
  "status.seeding": "Роздається",
  "status.stalled": "Простоює",
  "status.propagating": "Поширення",
  "status.fetchingRepairData": "Отримання даних відновлення",
  "status.verifying": "Перевірка",
  "status.repairing": "Відновлення",
  "status.extracting": "Розпакування",
  "status.postProcessing": "Постобробка",
  "status.awaitingQueueScripts": "Очікування скриптів черги",
  "status.moving": "Переміщення",
  "status.sending": "Надсилання на ресурс",
  "status.complete": "Завершено",
  "status.failed": "Не вдалося",
  "status.paused": "Призупинено",
  "status.finalizing": "Завершення",
  "status.cancelled": "Скасовано",
  "phase.downloading": "Завантаження",
  "phase.repairing": "Відновлення",
  "phase.extracting": "Розпакування",
  "phase.moving": "Переміщення",
  "phase.sending": "Надсилання на ресурс",

  // Actions
  "action.pause": "Призупинити",
  "action.resume": "Продовжити",
  "action.cancel": "Скасувати",
  "action.apply": "Застосувати",
  "action.delete": "Видалити",
  "action.refresh": "Оновити",
  "action.previous": "Назад",
  "action.next": "Далі",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Ці завантаження буде зупинено, і їх не можна буде продовжити.",
  "bulk.selected": "Вибрано: {{count}}",

  // Upload page
  "upload.noCategory": "Без категорії",
  "upload.priorityLow": "Низький",
  "upload.priorityNormal": "Звичайний",
  "upload.priorityHigh": "Високий",
  "upload.removeFile": "Вилучити файл",
  "upload.rejected": "Сервер відхилив надсилання.",
  "upload.stageExpired":
    "Термін дії підготовленого надсилання минув. Додайте файл ще раз.",

  // Jobs page
  "jobs.egressQuotaBadge": "Квота виходу",
  "jobs.egressQuotaEta": "До {{resetAt}}",
  "jobs.serverQuotaBadge": "Квота сервера",
  "jobs.serverQuotaEta": "Очікування квоти сервера",
  "jobs.speedTestBadge": "Тестування",
  "jobs.wifiBadge": "Немає Wi-Fi",

  // Table headers
  "table.name": "Назва",
  "table.status": "Стан",
  "table.priority": "Пріоритет",
  "table.progress": "Прогрес",
  "table.size": "Розмір",

  // Timeline
  "timeline.finalizingDownload": "Завершення завантаження",
  "timeline.totalDuration": "Усього",

  // Settings page
  "settings.unlimited": "Без обмежень",

  // History page
  "history.filterAll": "Усі",
  "table.category": "Категорія",
  "table.rowsPerPage": "Рядків на сторінці",

  // Servers page
  "servers.password": "Пароль",

  // Categories
  "categories.title": "Категорії",

  // General settings
  "settings.saving": "Збереження…",

  // Metrics labels
  "metrics.downloaded": "Завантажено",
  "metrics.decoded": "Декодовано",
  "metrics.committed": "Записано",
  "metrics.downloadSpeed": "Швидкість завантаження",
  "metrics.downloadQueue": "Черга завантаження",
  "metrics.decodePending": "Очікують декодування",
  "metrics.commitPending": "Очікують запису",
  "metrics.writeBufferedBytes": "Байти в буфері запису",
  "metrics.writeBufferedSegments": "Сегменти в буфері запису",
  "metrics.segmentsDownloaded": "Завантажено сегментів",
  "metrics.segmentsDecoded": "Декодовано сегментів",
  "metrics.segmentsCommitted": "Записано сегментів",
  "metrics.articlesNotFound": "Статей не знайдено",
  "metrics.decodeErrors": "Помилки декодування",
  "metrics.crcErrors": "Помилки CRC",
  "metrics.recoveryQueue": "Черга відновлення",
  "metrics.articlesPerSec": "Статей / с",
  "metrics.decodeRate": "Швидкість декодування",
  "metrics.verifyActive": "Активні перевірки",
  "metrics.repairActive": "Активні відновлення",
  "metrics.extractActive": "Активні розпакування",
  "metrics.segmentsRetried": "Повторені сегменти",
  "metrics.failedPermanent": "Остаточні помилки",
  "metrics.serverBodyDepth": "Глибина BODY",
  "metrics.serverBodyDepthSequential": "посл.",
  "metrics.serverLatencyBand.good": "добра",
  "metrics.serverLatencyBand.moderate": "помірна",
  "metrics.serverLatencyBand.slow": "повільна",
  "metrics.range10m": "10 хв",
  "metrics.range1h": "1 год",
  "metrics.range6h": "6 год",
  "metrics.range24h": "24 год",
  "metrics.range7d": "7 дн",
  "metrics.range30d": "30 дн",
  "metrics.downloadThroughputChart": "Пропускна здатність завантаження",
  "metrics.downloadThroughputDesc":
    "Потік байтів за секунду, обчислений зі збережених лічильників завантаження, декодування та запису.",
  "metrics.segmentsChart": "Сегменти",
  "metrics.segmentsDesc":
    "Як швидко конвеєр завантажує, декодує, записує, повторює сегменти та зазнає з ними невдач.",
  "metrics.errorsChart": "Помилки",
  "metrics.errorsDesc":
    "Частота збоїв за лічильниками, що виявляє пропуски статей, помилки декодування та проблеми CRC.",
  "metrics.downloadSpeedChart": "Швидкість завантаження",
  "metrics.downloadSpeedDesc":
    "Необроблена виміряна швидкість завантаження, як її повідомляє експортер метрик конвеєра.",
  "metrics.queueDepthsChart": "Глибина черг",
  "metrics.queueDepthsDesc":
    "Зростання відставання на етапах завантаження, декодування, запису та відновлення.",
  "metrics.activeWorkersChart": "Активні обробники",
  "metrics.activeWorkersDesc":
    "Поточне навантаження обробників на етапах перевірки, відновлення та розпакування.",
  "metrics.writeBufferChart": "Буфер запису",
  "metrics.writeBufferDesc":
    "Байти та кількість сегментів у буфері, що очікують запису на диск.",
  "metrics.throughputRatesChart": "Показники пропускної здатності",
  "metrics.throughputRatesDesc":
    "Поточна кількість статей за секунду поряд із пропускною здатністю декодування для швидкої перевірки темпу.",

  // API Keys
  "action.save": "Зберегти",

  // Duplicate handling
  "upload.forceDesc":
    "Прийняти це надсилання попри правила дублікатів за змістом і відбитком статей. Конфлікти ідемпотентності все одно діють.",
  ...nextUk,
};

export default uk;
