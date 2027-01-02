// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextDa } from "../../../next/i18n/da.ts";

const da: LocaleDictionary = {
  "settings.networking": "Netværk",
  "settings.networkOverview": "Oversigt",
  "settings.networkEgress": "Udgående trafik",
  "settings.networkRoutes": "Ruter",
  "settings.proxies": "Proxyer",

  // Navigation
  "nav.settings": "Indstillinger",
  "nav.sponsor": "Sponsorér",
  // In-application upgrade
  "applicationUpgrade.title": "Programopdatering",
  "applicationUpgrade.upToDate": "Weaver v{{version}} er opdateret.",
  "applicationUpgrade.available": "Weaver v{{version}} er tilgængelig.",
  "applicationUpgrade.install": "Installer v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver kan ikke opdatere denne installation inde fra programmet ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "opdateringer i appen er slået fra",
  "applicationUpgrade.eligibility.managed_by_docker": "den kører i Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "den administreres af Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "en Windows-supervisor administrerer den",
  "applicationUpgrade.eligibility.managed_by_winget":
    "den administreres af WinGet",
  "applicationUpgrade.eligibility.eligible": "den kan opdateres",
  "applicationUpgrade.eligibility.unsupported_layout":
    "dens mappestruktur understøttes ikke",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "dens mappe er skrivebeskyttet",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS kører appen fra en midlertidig kopi",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "appen ligger på en skrivebeskyttet enhed",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "appen blev ikke startet fra sit menulinjeikon",
  "applicationUpgrade.failed":
    "Opdateringen til v{{version}} mislykkedes: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub er midlertidigt utilgængelig. Prøv at opdatere igen senere.",
  "applicationUpgrade.completed": "Opdateret til v{{version}}.",
  "applicationUpgrade.phase.checking": "Kontrollerer udgivelsen…",
  "applicationUpgrade.phase.downloading": "Downloader v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verificerer downloaden…",
  "applicationUpgrade.phase.staging": "Udpakker opdateringen…",
  "applicationUpgrade.phase.applying": "Installerer v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Venter på tilladelse til at installere…",
  "applicationUpgrade.phase.restarting": "Genstarter Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Genstart computeren for at afslutte opdateringen.",
  "update.newVersionAria": "Åbn Weaver v{{version}} på GitHub i en ny fane",

  // System information
  "systemInfo.diagnosticsFailed": "Diagnosticeringspakken kunne ikke oprettes.",

  // Status labels
  "status.queued": "I kø",
  "status.downloading": "Downloader",
  "status.fetchingMetadata": "Henter metadata",
  "status.checkingFiles": "Kontrollerer filer",
  "status.seeding": "Seeder",
  "status.stalled": "Gået i stå",
  "status.propagating": "Udbredes",
  "status.fetchingRepairData": "Henter reparationsdata",
  "status.verifying": "Verificerer",
  "status.repairing": "Reparerer",
  "status.extracting": "Udpakker",
  "status.postProcessing": "Efterbehandling",
  "status.awaitingQueueScripts": "Venter på kø-scripts",
  "status.moving": "Flytter",
  "status.sending": "Sender til deling",
  "status.complete": "Færdig",
  "status.failed": "Mislykket",
  "status.paused": "På pause",
  "status.finalizing": "Afslutter",
  "status.cancelled": "Annulleret",
  "phase.downloading": "Downloader",
  "phase.repairing": "Reparerer",
  "phase.extracting": "Udpakker",
  "phase.moving": "Flytter",
  "phase.sending": "Sender til deling",

  // Actions
  "action.pause": "Pause",
  "action.resume": "Genoptag",
  "action.cancel": "Annuller",
  "action.apply": "Anvend",
  "action.delete": "Slet",
  "action.refresh": "Opdater",
  "action.previous": "Forrige",
  "action.next": "Næste",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Disse downloads bliver stoppet og kan ikke genoptages.",
  "bulk.selected": "{{count}} valgt",

  // Upload page
  "upload.noCategory": "Ingen kategori",
  "upload.priorityLow": "Lav",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Høj",
  "upload.removeFile": "Fjern fil",
  "upload.rejected": "Serveren afviste uploaden.",
  "upload.stageExpired": "Den klargjorte upload er udløbet. Tilføj filen igen.",

  // Jobs page
  "jobs.egressQuotaBadge": "Kvote for udgående trafik",
  "jobs.egressQuotaEta": "Indtil {{resetAt}}",
  "jobs.serverQuotaBadge": "Serverkvote",
  "jobs.serverQuotaEta": "Venter på serverkvote",
  "jobs.speedTestBadge": "Tester",
  "jobs.wifiBadge": "Intet wi-fi",

  // Table headers
  "table.name": "Navn",
  "table.status": "Status",
  "table.priority": "Prioritet",
  "table.progress": "Fremskridt",
  "table.size": "Størrelse",

  // Timeline
  "timeline.finalizingDownload": "Afslutter download",
  "timeline.totalDuration": "I alt",

  // Settings page
  "settings.unlimited": "Ubegrænset",

  // History page
  "history.filterAll": "Alle",
  "table.category": "Kategori",
  "table.rowsPerPage": "Rækker pr. side",

  // Servers page
  "servers.password": "Adgangskode",

  // Categories
  "categories.title": "Kategorier",

  // General settings
  "settings.saving": "Gemmer…",

  // Metrics labels
  "metrics.downloaded": "Downloadet",
  "metrics.decoded": "Afkodet",
  "metrics.committed": "Skrevet",
  "metrics.downloadSpeed": "Downloadhastighed",
  "metrics.downloadQueue": "Downloadkø",
  "metrics.decodePending": "Venter på afkodning",
  "metrics.commitPending": "Venter på skrivning",
  "metrics.writeBufferedBytes": "Bufferede bytes til skrivning",
  "metrics.writeBufferedSegments": "Bufferede segmenter til skrivning",
  "metrics.segmentsDownloaded": "Downloadede segmenter",
  "metrics.segmentsDecoded": "Afkodede segmenter",
  "metrics.segmentsCommitted": "Skrevne segmenter",
  "metrics.articlesNotFound": "Artikler ikke fundet",
  "metrics.decodeErrors": "Afkodningsfejl",
  "metrics.crcErrors": "CRC-fejl",
  "metrics.recoveryQueue": "Gendannelseskø",
  "metrics.articlesPerSec": "Artikler/s",
  "metrics.decodeRate": "Afkodningshastighed",
  "metrics.verifyActive": "Aktive verificeringer",
  "metrics.repairActive": "Aktive reparationer",
  "metrics.extractActive": "Aktive udpakninger",
  "metrics.segmentsRetried": "Segmenter forsøgt igen",
  "metrics.failedPermanent": "Permanent mislykket",
  "metrics.serverBodyDepth": "BODY-dybde",
  "metrics.serverBodyDepthSequential": "sekv.",
  "metrics.serverLatencyBand.good": "god",
  "metrics.serverLatencyBand.moderate": "middel",
  "metrics.serverLatencyBand.slow": "langsom",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 t",
  "metrics.range6h": "6 t",
  "metrics.range24h": "24 t",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Downloadgennemløb",
  "metrics.downloadThroughputDesc":
    "Bytestrøm pr. sekund udledt af de gemte tællere for download, afkodning og skrivning.",
  "metrics.segmentsChart": "Segmenter",
  "metrics.segmentsDesc":
    "Hvor hurtigt pipelinen downloader, afkoder, skriver, forsøger igen og opgiver segmenter.",
  "metrics.errorsChart": "Fejl",
  "metrics.errorsDesc":
    "Fejlrater udledt af tællerne, som afslører huller i artikler, afkodningsfejl og CRC-problemer.",
  "metrics.downloadSpeedChart": "Downloadhastighed",
  "metrics.downloadSpeedDesc":
    "Rå målt downloadhastighed, som rapporteret af pipelinens live-eksportør af målinger.",
  "metrics.queueDepthsChart": "Kødybder",
  "metrics.queueDepthsDesc":
    "Opbygning af kø på tværs af download, afkodning, skrivning og gendannelse.",
  "metrics.activeWorkersChart": "Aktive workers",
  "metrics.activeWorkersDesc":
    "Aktuel belastning af workers på tværs af verificering, reparation og udpakning.",
  "metrics.writeBufferChart": "Skrivebuffer",
  "metrics.writeBufferDesc":
    "Bufferede bytes og antal bufferede segmenter, der venter på at blive skrevet til disken.",
  "metrics.throughputRatesChart": "Gennemløbsrater",
  "metrics.throughputRatesDesc":
    "Aktuelle artikler pr. sekund ved siden af afkodningsgennemløbet til et hurtigt tjek af tempoet.",

  // API Keys
  "action.save": "Gem",

  // Duplicate handling
  "upload.forceDesc":
    "Accepter denne indsendelse trods politikken for semantiske dubletter og dubletter efter artikelfingeraftryk. Idempotens-konflikter gælder stadig.",
  ...nextDa,
};

export default da;
