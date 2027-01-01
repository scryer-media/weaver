// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextDe } from "../../../next/i18n/de.ts";

const de: LocaleDictionary = {
  "settings.networking": "Netzwerk",
  "settings.networkOverview": "Übersicht",
  "settings.networkEgress": "Egress",
  "settings.networkRoutes": "Routen",
  "settings.proxies": "Proxys",

  // Navigation
  "nav.settings": "Einstellungen",
  "nav.sponsor": "Sponsern",
  // In-application upgrade
  "applicationUpgrade.title": "Anwendungsupdate",
  "applicationUpgrade.upToDate": "Weaver v{{version}} ist aktuell.",
  "applicationUpgrade.available": "Weaver v{{version}} ist verfügbar.",
  "applicationUpgrade.install": "v{{version}} installieren",
  "applicationUpgrade.notEligible":
    "Weaver kann diese Installation nicht innerhalb der Anwendung aktualisieren ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "Updates in der Anwendung sind ausgeschaltet",
  "applicationUpgrade.eligibility.managed_by_docker": "sie läuft in Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "sie wird von Homebrew verwaltet",
  "applicationUpgrade.eligibility.windows_supervised":
    "ein Windows-Supervisor verwaltet sie",
  "applicationUpgrade.eligibility.managed_by_winget":
    "sie wird von WinGet verwaltet",
  "applicationUpgrade.eligibility.eligible": "sie kann aktualisiert werden",
  "applicationUpgrade.eligibility.unsupported_layout":
    "ihre Ordnerstruktur wird nicht unterstützt",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "ihr Ordner ist nicht beschreibbar",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS führt die App aus einer temporären Kopie aus",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "die App liegt auf einem schreibgeschützten Volume",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "die App wurde nicht über ihr Menüleistensymbol gestartet",
  "applicationUpgrade.failed":
    "Das Update auf v{{version}} ist fehlgeschlagen: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub ist vorübergehend nicht verfügbar. Bitte versuchen Sie das Update später erneut.",
  "applicationUpgrade.completed": "Auf v{{version}} aktualisiert.",
  "applicationUpgrade.phase.checking": "Release wird geprüft …",
  "applicationUpgrade.phase.downloading": "v{{version}} wird heruntergeladen …",
  "applicationUpgrade.phase.verifying": "Download wird überprüft …",
  "applicationUpgrade.phase.staging": "Update wird entpackt …",
  "applicationUpgrade.phase.applying": "v{{version}} wird installiert …",
  "applicationUpgrade.phase.awaiting_elevation":
    "Warten auf Installationsberechtigung …",
  "applicationUpgrade.phase.restarting": "Weaver wird neu gestartet …",
  "applicationUpgrade.phase.reboot_required":
    "Starten Sie diesen Computer neu, um das Update abzuschließen.",
  "update.newVersionAria":
    "Weaver v{{version}} auf GitHub in einem neuen Tab öffnen",

  // System information
  "systemInfo.diagnosticsFailed":
    "Das Diagnosepaket konnte nicht erstellt werden.",

  // Status labels
  "status.queued": "Eingereiht",
  "status.downloading": "Wird heruntergeladen",
  "status.fetchingMetadata": "Metadaten werden abgerufen",
  "status.checkingFiles": "Dateien werden geprüft",
  "status.seeding": "Wird geseedet",
  "status.stalled": "Stockt",
  "status.propagating": "Verbreitung läuft",
  "status.fetchingRepairData": "Reparaturdaten werden abgerufen",
  "status.verifying": "Wird verifiziert",
  "status.repairing": "Wird repariert",
  "status.extracting": "Wird entpackt",
  "status.postProcessing": "Nachbearbeitung",
  "status.awaitingQueueScripts": "Warte auf Warteschlangenskripte",
  "status.moving": "Wird verschoben",
  "status.sending": "Wird an Freigabe gesendet",
  "status.complete": "Abgeschlossen",
  "status.failed": "Fehlgeschlagen",
  "status.paused": "Pausiert",
  "status.finalizing": "Wird abgeschlossen",
  "status.cancelled": "Abgebrochen",
  "phase.downloading": "Wird heruntergeladen",
  "phase.repairing": "Wird repariert",
  "phase.extracting": "Wird entpackt",
  "phase.moving": "Wird verschoben",
  "phase.sending": "Wird an Freigabe gesendet",

  // Actions
  "action.pause": "Pause",
  "action.resume": "Fortsetzen",
  "action.cancel": "Abbrechen",
  "action.apply": "Übernehmen",
  "action.delete": "Löschen",
  "action.refresh": "Aktualisieren",
  "action.previous": "Vorherige",
  "action.next": "Nächste",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Diese Downloads werden gestoppt und können nicht fortgesetzt werden.",
  "bulk.selected": "{{count}} ausgewählt",

  // Upload page
  "upload.noCategory": "Keine Kategorie",
  "upload.priorityLow": "Niedrig",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Hoch",
  "upload.removeFile": "Datei entfernen",
  "upload.rejected": "Der Upload wurde vom Server abgelehnt.",
  "upload.stageExpired":
    "Der bereitgestellte Upload ist abgelaufen. Füge die Datei erneut hinzu.",

  // Jobs page
  "jobs.egressQuotaBadge": "Egress-Kontingent",
  "jobs.egressQuotaEta": "Bis {{resetAt}}",
  "jobs.serverQuotaBadge": "Serverkontingent",
  "jobs.serverQuotaEta": "Warten auf Serverkontingent",
  "jobs.speedTestBadge": "Testlauf",
  "jobs.wifiBadge": "Kein WLAN",

  // Table headers
  "table.name": "Name",
  "table.status": "Status",
  "table.priority": "Priorität",
  "table.progress": "Fortschritt",
  "table.size": "Größe",

  // Timeline
  "timeline.finalizingDownload": "Download wird finalisiert",
  "timeline.totalDuration": "Gesamt",

  // Settings page
  "settings.unlimited": "Unbegrenzt",

  // History page
  "history.filterAll": "Alle",
  "table.category": "Kategorie",
  "table.rowsPerPage": "Zeilen pro Seite",

  // Servers page
  "servers.password": "Passwort",

  // Categories
  "categories.title": "Kategorien",

  // General settings
  "settings.saving": "Speichert…",

  // Metrics labels
  "metrics.downloaded": "Heruntergeladen",
  "metrics.decoded": "Dekodiert",
  "metrics.committed": "Geschrieben",
  "metrics.downloadSpeed": "Downloadgeschwindigkeit",
  "metrics.downloadQueue": "Download-Warteschlange",
  "metrics.decodePending": "Dekodierung ausstehend",
  "metrics.commitPending": "Schreibvorgang ausstehend",
  "metrics.writeBufferedBytes": "Gepufferte Bytes",
  "metrics.writeBufferedSegments": "Gepufferte Segmente",
  "metrics.segmentsDownloaded": "Segmente heruntergeladen",
  "metrics.segmentsDecoded": "Segmente dekodiert",
  "metrics.segmentsCommitted": "Segmente geschrieben",
  "metrics.articlesNotFound": "Artikel nicht gefunden",
  "metrics.decodeErrors": "Dekodierfehler",
  "metrics.crcErrors": "CRC-Fehler",
  "metrics.recoveryQueue": "Wiederherstellungswarteschlange",
  "metrics.articlesPerSec": "Artikel / Sek.",
  "metrics.decodeRate": "Dekodierrate",
  "metrics.verifyActive": "Verifizierung aktiv",
  "metrics.repairActive": "Reparatur aktiv",
  "metrics.extractActive": "Entpacken aktiv",
  "metrics.segmentsRetried": "Segmente wiederholt",
  "metrics.failedPermanent": "Dauerhaft fehlgeschlagen",
  "metrics.serverBodyDepth": "BODY-Tiefe",
  "metrics.serverBodyDepthSequential": "seq.",
  "metrics.serverLatencyBand.good": "gut",
  "metrics.serverLatencyBand.moderate": "mäßig",
  "metrics.serverLatencyBand.slow": "langsam",
  "metrics.range10m": "10 Min.",
  "metrics.range1h": "1 Std.",
  "metrics.range6h": "6 Std.",
  "metrics.range24h": "24 Std.",
  "metrics.range7d": "7 T.",
  "metrics.range30d": "30 T.",
  "metrics.downloadThroughputChart": "Download-Durchsatz",
  "metrics.downloadThroughputDesc":
    "Bytefluss pro Sekunde, abgeleitet aus den gespeicherten Zählern für Download, Dekodierung und Schreiben.",
  "metrics.segmentsChart": "Segmente",
  "metrics.segmentsDesc":
    "Wie schnell die Pipeline Segmente herunterlädt, dekodiert, schreibt, wiederholt und verwirft.",
  "metrics.errorsChart": "Fehler",
  "metrics.errorsDesc":
    "Aus Zählern abgeleitete Fehlerraten, die Artikellücken, Dekodierfehler und CRC-Probleme sichtbar machen.",
  "metrics.downloadSpeedChart": "Downloadgeschwindigkeit",
  "metrics.downloadSpeedDesc":
    "Unverarbeitete Messwerte der Downloadgeschwindigkeit, wie sie der Live-Metrikexport der Pipeline meldet.",
  "metrics.queueDepthsChart": "Warteschlangentiefen",
  "metrics.queueDepthsDesc":
    "Wachstum des Rückstands über die Stufen Download, Dekodierung, Schreiben und Wiederherstellung.",
  "metrics.activeWorkersChart": "Aktive Worker",
  "metrics.activeWorkersDesc":
    "Aktuelle Worker-Auslastung in den Stufen Verifizierung, Reparatur und Entpacken.",
  "metrics.writeBufferChart": "Schreibpuffer",
  "metrics.writeBufferDesc":
    "Gepufferte Bytes und gepufferte Segmente, die noch auf den Datenträger geschrieben werden müssen.",
  "metrics.throughputRatesChart": "Durchsatzraten",
  "metrics.throughputRatesDesc":
    "Aktuelle Artikel pro Sekunde neben dem Dekodierdurchsatz für einen schnellen Blick auf das Tempo.",

  // API Keys
  "action.save": "Speichern",

  // Duplicate handling
  "upload.forceDesc":
    "Akzeptiert diese Übermittlung trotz semantischer und Artikel-Duplikatrichtlinie. Idempotenzkonflikte bleiben bestehen.",
  ...nextDe,
};

export default de;
