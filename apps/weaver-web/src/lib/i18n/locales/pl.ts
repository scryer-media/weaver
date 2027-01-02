// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextPl } from "../../../next/i18n/pl.ts";

const pl: LocaleDictionary = {
  "settings.networking": "Sieć",
  "settings.networkOverview": "Przegląd",
  "settings.networkEgress": "Ruch wychodzący",
  "settings.networkRoutes": "Trasy",
  "settings.proxies": "Serwery proxy",

  // Navigation
  "nav.settings": "Ustawienia",
  "nav.sponsor": "Wesprzyj",
  // In-application upgrade
  "applicationUpgrade.title": "Aktualizacja aplikacji",
  "applicationUpgrade.upToDate": "Weaver v{{version}} jest aktualny.",
  "applicationUpgrade.available": "Dostępny jest Weaver v{{version}}.",
  "applicationUpgrade.install": "Zainstaluj v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver nie może zaktualizować tej instalacji z poziomu aplikacji ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "aktualizacje w aplikacji są wyłączone",
  "applicationUpgrade.eligibility.managed_by_docker": "działa w Dockerze",
  "applicationUpgrade.eligibility.managed_by_homebrew": "zarządza nią Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "zarządza nią nadzorca systemu Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "zarządza nią WinGet",
  "applicationUpgrade.eligibility.eligible": "można ją zaktualizować",
  "applicationUpgrade.eligibility.unsupported_layout":
    "układ jej folderu nie jest obsługiwany",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "jej folder nie pozwala na zapis",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS uruchamia aplikację z tymczasowej kopii",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "aplikacja znajduje się na woluminie tylko do odczytu",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "aplikacji nie uruchomiono z jej ikony na pasku menu",
  "applicationUpgrade.failed":
    "Aktualizacja do v{{version}} nie powiodła się: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub jest chwilowo niedostępny. Spróbuj zaktualizować ponownie później.",
  "applicationUpgrade.completed": "Zaktualizowano do v{{version}}.",
  "applicationUpgrade.phase.checking": "Sprawdzanie wydania…",
  "applicationUpgrade.phase.downloading": "Pobieranie v{{version}}…",
  "applicationUpgrade.phase.verifying": "Weryfikacja pobranego pliku…",
  "applicationUpgrade.phase.staging": "Rozpakowywanie aktualizacji…",
  "applicationUpgrade.phase.applying": "Instalowanie v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Oczekiwanie na zgodę na instalację…",
  "applicationUpgrade.phase.restarting": "Ponowne uruchamianie Weavera…",
  "applicationUpgrade.phase.reboot_required":
    "Uruchom ponownie komputer, aby dokończyć aktualizację.",
  "update.newVersionAria":
    "Otwórz Weaver v{{version}} w serwisie GitHub w nowej karcie",

  // System information
  "systemInfo.diagnosticsFailed":
    "Nie udało się utworzyć pakietu diagnostycznego.",

  // Status labels
  "status.queued": "W kolejce",
  "status.downloading": "Pobieranie",
  "status.fetchingMetadata": "Pobieranie metadanych",
  "status.checkingFiles": "Sprawdzanie plików",
  "status.seeding": "Seedowanie",
  "status.stalled": "Zastój",
  "status.propagating": "Propagacja",
  "status.fetchingRepairData": "Pobieranie danych naprawczych",
  "status.verifying": "Weryfikacja",
  "status.repairing": "Naprawianie",
  "status.extracting": "Rozpakowywanie",
  "status.postProcessing": "Przetwarzanie końcowe",
  "status.awaitingQueueScripts": "Oczekiwanie na skrypty kolejki",
  "status.moving": "Przenoszenie",
  "status.sending": "Wysyłanie do udziału",
  "status.complete": "Ukończone",
  "status.failed": "Nieudane",
  "status.paused": "Wstrzymane",
  "status.finalizing": "Finalizowanie",
  "status.cancelled": "Anulowane",
  "phase.downloading": "Pobieranie",
  "phase.repairing": "Naprawianie",
  "phase.extracting": "Rozpakowywanie",
  "phase.moving": "Przenoszenie",
  "phase.sending": "Wysyłanie do udziału",

  // Actions
  "action.pause": "Wstrzymaj",
  "action.resume": "Wznów",
  "action.cancel": "Anuluj",
  "action.apply": "Zastosuj",
  "action.delete": "Usuń",
  "action.refresh": "Odśwież",
  "action.previous": "Poprzednia",
  "action.next": "Następna",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Te pobierania zostaną zatrzymane i nie będzie można ich wznowić.",
  "bulk.selected": "Zaznaczono: {{count}}",

  // Upload page
  "upload.noCategory": "Bez kategorii",
  "upload.priorityLow": "Niski",
  "upload.priorityNormal": "Normalny",
  "upload.priorityHigh": "Wysoki",
  "upload.removeFile": "Usuń plik",
  "upload.rejected": "Serwer odrzucił przesłany plik.",
  "upload.stageExpired": "Przygotowany plik wygasł. Dodaj go ponownie.",

  // Jobs page
  "jobs.egressQuotaBadge": "Limit wyjścia",
  "jobs.egressQuotaEta": "Do {{resetAt}}",
  "jobs.serverQuotaBadge": "Limit serwera",
  "jobs.serverQuotaEta": "Oczekiwanie na limit serwera",
  "jobs.speedTestBadge": "Test",
  "jobs.wifiBadge": "Brak Wi-Fi",

  // Table headers
  "table.name": "Nazwa",
  "table.status": "Status",
  "table.priority": "Priorytet",
  "table.progress": "Postęp",
  "table.size": "Rozmiar",

  // Timeline
  "timeline.finalizingDownload": "Finalizowanie pobierania",
  "timeline.totalDuration": "Łącznie",

  // Settings page
  "settings.unlimited": "Bez limitu",

  // History page
  "history.filterAll": "Wszystkie",
  "table.category": "Kategoria",
  "table.rowsPerPage": "Wierszy na stronę",

  // Servers page
  "servers.password": "Hasło",

  // Categories
  "categories.title": "Kategorie",

  // General settings
  "settings.saving": "Zapisywanie…",

  // Metrics labels
  "metrics.downloaded": "Pobrano",
  "metrics.decoded": "Zdekodowano",
  "metrics.committed": "Zapisano",
  "metrics.downloadSpeed": "Prędkość pobierania",
  "metrics.downloadQueue": "Kolejka pobierania",
  "metrics.decodePending": "Czeka na dekodowanie",
  "metrics.commitPending": "Czeka na zapis",
  "metrics.writeBufferedBytes": "Bajty w buforze zapisu",
  "metrics.writeBufferedSegments": "Segmenty w buforze zapisu",
  "metrics.segmentsDownloaded": "Pobrane segmenty",
  "metrics.segmentsDecoded": "Zdekodowane segmenty",
  "metrics.segmentsCommitted": "Zapisane segmenty",
  "metrics.articlesNotFound": "Nieznalezione artykuły",
  "metrics.decodeErrors": "Błędy dekodowania",
  "metrics.crcErrors": "Błędy CRC",
  "metrics.recoveryQueue": "Kolejka odzyskiwania",
  "metrics.articlesPerSec": "Artykuły / s",
  "metrics.decodeRate": "Tempo dekodowania",
  "metrics.verifyActive": "Aktywna weryfikacja",
  "metrics.repairActive": "Aktywna naprawa",
  "metrics.extractActive": "Aktywne rozpakowywanie",
  "metrics.segmentsRetried": "Ponowione segmenty",
  "metrics.failedPermanent": "Trwale nieudane",
  "metrics.serverBodyDepth": "Głębokość BODY",
  "metrics.serverBodyDepthSequential": "sekw.",
  "metrics.serverLatencyBand.good": "dobre",
  "metrics.serverLatencyBand.moderate": "umiarkowane",
  "metrics.serverLatencyBand.slow": "wolne",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Przepustowość pobierania",
  "metrics.downloadThroughputDesc":
    "Przepływ bajtów na sekundę wyliczony z zapisanych liczników pobierania, dekodowania i zapisu.",
  "metrics.segmentsChart": "Segmenty",
  "metrics.segmentsDesc":
    "Jak szybko potok pobiera, dekoduje, zapisuje, ponawia i odrzuca segmenty.",
  "metrics.errorsChart": "Błędy",
  "metrics.errorsDesc":
    "Częstość błędów wyliczona z liczników, ujawniająca luki w artykułach, błędy dekodowania i problemy z CRC.",
  "metrics.downloadSpeedChart": "Prędkość pobierania",
  "metrics.downloadSpeedDesc":
    "Surowa, próbkowana prędkość pobierania zgłaszana przez eksporter metryk potoku na żywo.",
  "metrics.queueDepthsChart": "Głębokość kolejek",
  "metrics.queueDepthsDesc":
    "Narastanie zaległości na etapach pobierania, dekodowania, zapisu i odzyskiwania.",
  "metrics.activeWorkersChart": "Aktywne procesy robocze",
  "metrics.activeWorkersDesc":
    "Bieżące obciążenie procesów roboczych na etapach weryfikacji, naprawy i rozpakowywania.",
  "metrics.writeBufferChart": "Bufor zapisu",
  "metrics.writeBufferDesc":
    "Bajty i segmenty w buforze, czekające na zapis na dysk.",
  "metrics.throughputRatesChart": "Wskaźniki przepustowości",
  "metrics.throughputRatesDesc":
    "Bieżąca liczba artykułów na sekundę obok przepustowości dekodowania — do szybkiej oceny tempa.",

  // API Keys
  "action.save": "Zapisz",

  // Duplicate handling
  "upload.forceDesc":
    "Przyjmij to zgłoszenie mimo zasad wykrywania duplikatów (semantycznych i według odcisku artykułów). Konflikty idempotencji nadal obowiązują.",
  ...nextPl,
};

export default pl;
