// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextSv } from "../../../next/i18n/sv.ts";

const sv: LocaleDictionary = {
  "settings.networking": "Nätverk",
  "settings.networkOverview": "Översikt",
  "settings.networkEgress": "Utgångar",
  "settings.networkRoutes": "Rutter",
  "settings.proxies": "Proxyer",

  // Navigation
  "nav.settings": "Inställningar",
  "nav.sponsor": "Sponsra",
  // In-application upgrade
  "applicationUpgrade.title": "Programuppdatering",
  "applicationUpgrade.upToDate": "Weaver v{{version}} är uppdaterad.",
  "applicationUpgrade.available": "Weaver v{{version}} finns tillgänglig.",
  "applicationUpgrade.install": "Installera v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver kan inte uppdatera den här installationen inifrån appen ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "uppdateringar i appen är avstängda",
  "applicationUpgrade.eligibility.managed_by_docker": "den körs i Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "den hanteras av Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "en Windows-övervakare hanterar den",
  "applicationUpgrade.eligibility.managed_by_winget": "den hanteras av WinGet",
  "applicationUpgrade.eligibility.eligible": "den kan uppdateras",
  "applicationUpgrade.eligibility.unsupported_layout":
    "dess mappstruktur stöds inte",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "dess mapp är skrivskyddad",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS kör appen från en tillfällig kopia",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "appen ligger på en skrivskyddad volym",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "appen startades inte från sin menyradsikon",
  "applicationUpgrade.failed":
    "Uppdateringen till v{{version}} misslyckades: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub är tillfälligt otillgängligt. Försök uppdatera igen senare.",
  "applicationUpgrade.completed": "Uppdaterad till v{{version}}.",
  "applicationUpgrade.phase.checking": "Kontrollerar versionen…",
  "applicationUpgrade.phase.downloading": "Laddar ner v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verifierar nedladdningen…",
  "applicationUpgrade.phase.staging": "Packar upp uppdateringen…",
  "applicationUpgrade.phase.applying": "Installerar v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Väntar på behörighet att installera…",
  "applicationUpgrade.phase.restarting": "Startar om Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Starta om datorn för att slutföra uppdateringen.",
  "update.newVersionAria": "Öppna Weaver v{{version}} på GitHub i en ny flik",

  // System information
  "systemInfo.diagnosticsFailed": "Diagnostikpaketet kunde inte skapas.",

  // Status labels
  "status.queued": "I kö",
  "status.downloading": "Laddar ner",
  "status.fetchingMetadata": "Hämtar metadata",
  "status.checkingFiles": "Kontrollerar filer",
  "status.seeding": "Distribuerar",
  "status.stalled": "Avstannad",
  "status.propagating": "Väntar på spridning",
  "status.fetchingRepairData": "Hämtar reparationsdata",
  "status.verifying": "Verifierar",
  "status.repairing": "Reparerar",
  "status.extracting": "Extraherar",
  "status.postProcessing": "Efterbehandling",
  "status.awaitingQueueScripts": "Väntar på köskript",
  "status.moving": "Flyttar",
  "status.sending": "Skickar till resursen",
  "status.complete": "Färdig",
  "status.failed": "Misslyckades",
  "status.paused": "Pausad",
  "status.finalizing": "Slutför",
  "status.cancelled": "Avbruten",
  "phase.downloading": "Laddar ner",
  "phase.repairing": "Reparerar",
  "phase.extracting": "Extraherar",
  "phase.moving": "Flyttar",
  "phase.sending": "Skickar till resursen",

  // Actions
  "action.pause": "Pausa",
  "action.resume": "Återuppta",
  "action.cancel": "Avbryt",
  "action.apply": "Verkställ",
  "action.delete": "Radera",
  "action.refresh": "Uppdatera",
  "action.previous": "Föregående",
  "action.next": "Nästa",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Dessa nedladdningar stoppas och kan inte återupptas.",
  "bulk.selected": "{{count}} markerade",

  // Upload page
  "upload.noCategory": "Ingen kategori",
  "upload.priorityLow": "Låg",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Hög",
  "upload.removeFile": "Ta bort fil",
  "upload.rejected": "Uppladdningen avvisades av servern.",
  "upload.stageExpired":
    "Den förberedda uppladdningen har gått ut. Lägg till filen igen.",

  // Jobs page
  "jobs.egressQuotaBadge": "Utgångskvot",
  "jobs.egressQuotaEta": "Till {{resetAt}}",
  "jobs.serverQuotaBadge": "Serverkvot",
  "jobs.serverQuotaEta": "Väntar på serverkvot",
  "jobs.speedTestBadge": "Testar",
  "jobs.wifiBadge": "Inget wifi",

  // Table headers
  "table.name": "Namn",
  "table.status": "Status",
  "table.priority": "Prioritet",
  "table.progress": "Förlopp",
  "table.size": "Storlek",

  // Timeline
  "timeline.finalizingDownload": "Slutför nedladdning",
  "timeline.totalDuration": "Totalt",

  // Settings page
  "settings.unlimited": "Obegränsat",

  // History page
  "history.filterAll": "Alla",
  "table.category": "Kategori",
  "table.rowsPerPage": "Rader per sida",

  // Servers page
  "servers.password": "Lösenord",

  // Categories
  "categories.title": "Kategorier",

  // General settings
  "settings.saving": "Sparar…",

  // Metrics labels
  "metrics.downloaded": "Nedladdat",
  "metrics.decoded": "Avkodat",
  "metrics.committed": "Skrivet",
  "metrics.downloadSpeed": "Nedladdningshastighet",
  "metrics.downloadQueue": "Nedladdningskö",
  "metrics.decodePending": "Väntar på avkodning",
  "metrics.commitPending": "Väntar på skrivning",
  "metrics.writeBufferedBytes": "Byte i skrivbuffert",
  "metrics.writeBufferedSegments": "Segment i skrivbuffert",
  "metrics.segmentsDownloaded": "Nedladdade segment",
  "metrics.segmentsDecoded": "Avkodade segment",
  "metrics.segmentsCommitted": "Skrivna segment",
  "metrics.articlesNotFound": "Artiklar som saknas",
  "metrics.decodeErrors": "Avkodningsfel",
  "metrics.crcErrors": "CRC-fel",
  "metrics.recoveryQueue": "Återställningskö",
  "metrics.articlesPerSec": "Artiklar/s",
  "metrics.decodeRate": "Avkodningstakt",
  "metrics.verifyActive": "Verifiering aktiv",
  "metrics.repairActive": "Reparation aktiv",
  "metrics.extractActive": "Extrahering aktiv",
  "metrics.segmentsRetried": "Segment som försökts igen",
  "metrics.failedPermanent": "Slutgiltigt misslyckade",
  "metrics.serverBodyDepth": "BODY-djup",
  "metrics.serverBodyDepthSequential": "sekv",
  "metrics.serverLatencyBand.good": "bra",
  "metrics.serverLatencyBand.moderate": "måttlig",
  "metrics.serverLatencyBand.slow": "långsam",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Nedladdningsgenomströmning",
  "metrics.downloadThroughputDesc":
    "Byteflöde per sekund, beräknat från sparade räknare för nedladdning, avkodning och skrivning.",
  "metrics.segmentsChart": "Segment",
  "metrics.segmentsDesc":
    "Hur snabbt pipelinen laddar ner, avkodar, skriver, försöker igen med och misslyckas med segment.",
  "metrics.errorsChart": "Fel",
  "metrics.errorsDesc":
    "Felfrekvenser från räknarna som visar artikelluckor, avkodningsfel och CRC-problem.",
  "metrics.downloadSpeedChart": "Nedladdningshastighet",
  "metrics.downloadSpeedDesc":
    "Rå uppmätt nedladdningshastighet som rapporteras av pipelinens mätvärdesexport i realtid.",
  "metrics.queueDepthsChart": "Ködjup",
  "metrics.queueDepthsDesc":
    "Hur eftersläpningen växer i stegen nedladdning, avkodning, skrivning och återställning.",
  "metrics.activeWorkersChart": "Aktiva arbetare",
  "metrics.activeWorkersDesc":
    "Aktuell belastning på arbetarna i stegen verifiering, reparation och extrahering.",
  "metrics.writeBufferChart": "Skrivbuffert",
  "metrics.writeBufferDesc":
    "Buffrade byte och antal buffrade segment som väntar på att skrivas till disk.",
  "metrics.throughputRatesChart": "Genomströmning",
  "metrics.throughputRatesDesc":
    "Aktuella artiklar per sekund bredvid avkodningsgenomströmningen, för en snabb kontroll av takten.",

  // API Keys
  "action.save": "Spara",

  // Duplicate handling
  "upload.forceDesc":
    "Godta det här bidraget trots dubblettregeln för innehåll och artikelfingeravtryck. Idempotenskonflikter gäller fortfarande.",
  ...nextSv,
};

export default sv;
