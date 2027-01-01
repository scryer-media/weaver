// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextNb } from "../../../next/i18n/nb.ts";

const nb: LocaleDictionary = {
  "settings.networking": "Nettverk",
  "settings.networkOverview": "Oversikt",
  "settings.networkEgress": "Utgående trafikk",
  "settings.networkRoutes": "Ruter",
  "settings.proxies": "Proxyer",

  // Navigation
  "nav.settings": "Innstillinger",
  "nav.sponsor": "Spons",
  // In-application upgrade
  "applicationUpgrade.title": "Programoppdatering",
  "applicationUpgrade.upToDate": "Weaver v{{version}} er oppdatert.",
  "applicationUpgrade.available": "Weaver v{{version}} er tilgjengelig.",
  "applicationUpgrade.install": "Installer v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver kan ikke oppdatere denne installasjonen fra programmet ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "oppdateringer i appen er slått av",
  "applicationUpgrade.eligibility.managed_by_docker": "den kjører i Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "den administreres av Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "en Windows-supervisor administrerer den",
  "applicationUpgrade.eligibility.managed_by_winget":
    "den administreres av WinGet",
  "applicationUpgrade.eligibility.eligible": "den kan oppdateres",
  "applicationUpgrade.eligibility.unsupported_layout":
    "mappestrukturen støttes ikke",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "mappen er skrivebeskyttet",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS kjører appen fra en midlertidig kopi",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "appen ligger på et skrivebeskyttet volum",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "appen ble ikke startet fra menylinjeikonet sitt",
  "applicationUpgrade.failed":
    "Oppdateringen til v{{version}} mislyktes: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub er midlertidig utilgjengelig. Prøv å oppdatere igjen senere.",
  "applicationUpgrade.completed": "Oppdatert til v{{version}}.",
  "applicationUpgrade.phase.checking": "Kontrollerer utgivelsen…",
  "applicationUpgrade.phase.downloading": "Laster ned v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verifiserer nedlastingen…",
  "applicationUpgrade.phase.staging": "Pakker ut oppdateringen…",
  "applicationUpgrade.phase.applying": "Installerer v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Venter på tillatelse til å installere…",
  "applicationUpgrade.phase.restarting": "Starter Weaver på nytt…",
  "applicationUpgrade.phase.reboot_required":
    "Start datamaskinen på nytt for å fullføre oppdateringen.",
  "update.newVersionAria": "Åpne Weaver v{{version}} på GitHub i en ny fane",

  // System information
  "systemInfo.diagnosticsFailed": "Diagnostikkpakken kunne ikke opprettes.",

  // Status labels
  "status.queued": "I kø",
  "status.downloading": "Laster ned",
  "status.fetchingMetadata": "Henter metadata",
  "status.checkingFiles": "Kontrollerer filer",
  "status.seeding": "Deler",
  "status.stalled": "Står fast",
  "status.propagating": "Sprer seg",
  "status.fetchingRepairData": "Henter reparasjonsdata",
  "status.verifying": "Verifiserer",
  "status.repairing": "Reparerer",
  "status.extracting": "Pakker ut",
  "status.postProcessing": "Etterbehandling",
  "status.awaitingQueueScripts": "Venter på køskript",
  "status.moving": "Flytter",
  "status.sending": "Sender til deling",
  "status.complete": "Ferdig",
  "status.failed": "Mislyktes",
  "status.paused": "Pauset",
  "status.finalizing": "Fullfører",
  "status.cancelled": "Avbrutt",
  "phase.downloading": "Laster ned",
  "phase.repairing": "Reparerer",
  "phase.extracting": "Pakker ut",
  "phase.moving": "Flytter",
  "phase.sending": "Sender til deling",

  // Actions
  "action.pause": "Pause",
  "action.resume": "Gjenoppta",
  "action.cancel": "Avbryt",
  "action.apply": "Bruk",
  "action.delete": "Slett",
  "action.refresh": "Oppdater",
  "action.previous": "Forrige",
  "action.next": "Neste",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Disse nedlastingene stoppes og kan ikke gjenopptas.",
  "bulk.selected": "{{count}} valgt",

  // Upload page
  "upload.noCategory": "Ingen kategori",
  "upload.priorityLow": "Lav",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Høy",
  "upload.removeFile": "Fjern fil",
  "upload.rejected": "Serveren avviste opplastingen.",
  "upload.stageExpired":
    "Den klargjorte opplastingen er utløpt. Legg til filen på nytt.",

  // Jobs page
  "jobs.egressQuotaBadge": "Kvote for utgående trafikk",
  "jobs.egressQuotaEta": "Til {{resetAt}}",
  "jobs.serverQuotaBadge": "Serverkvote",
  "jobs.serverQuotaEta": "Venter på serverkvote",
  "jobs.speedTestBadge": "Tester",
  "jobs.wifiBadge": "Ikke Wi-Fi",

  // Table headers
  "table.name": "Navn",
  "table.status": "Status",
  "table.priority": "Prioritet",
  "table.progress": "Fremdrift",
  "table.size": "Størrelse",

  // Timeline
  "timeline.finalizingDownload": "Fullfører nedlasting",
  "timeline.totalDuration": "Totalt",

  // Settings page
  "settings.unlimited": "Ubegrenset",

  // History page
  "history.filterAll": "Alle",
  "table.category": "Kategori",
  "table.rowsPerPage": "Rader per side",

  // Servers page
  "servers.password": "Passord",

  // Categories
  "categories.title": "Kategorier",

  // General settings
  "settings.saving": "Lagrer…",

  // Metrics labels
  "metrics.downloaded": "Lastet ned",
  "metrics.decoded": "Dekodet",
  "metrics.committed": "Skrevet",
  "metrics.downloadSpeed": "Nedlastingshastighet",
  "metrics.downloadQueue": "Nedlastingskø",
  "metrics.decodePending": "Venter på dekoding",
  "metrics.commitPending": "Venter på skriving",
  "metrics.writeBufferedBytes": "Bufrede byte for skriving",
  "metrics.writeBufferedSegments": "Bufrede segmenter for skriving",
  "metrics.segmentsDownloaded": "Nedlastede segmenter",
  "metrics.segmentsDecoded": "Dekodede segmenter",
  "metrics.segmentsCommitted": "Skrevne segmenter",
  "metrics.articlesNotFound": "Artikler ikke funnet",
  "metrics.decodeErrors": "Dekodingsfeil",
  "metrics.crcErrors": "CRC-feil",
  "metrics.recoveryQueue": "Gjenopprettingskø",
  "metrics.articlesPerSec": "Artikler/s",
  "metrics.decodeRate": "Dekodingshastighet",
  "metrics.verifyActive": "Aktive verifiseringer",
  "metrics.repairActive": "Aktive reparasjoner",
  "metrics.extractActive": "Aktive utpakkinger",
  "metrics.segmentsRetried": "Segmenter forsøkt på nytt",
  "metrics.failedPermanent": "Permanent mislykket",
  "metrics.serverBodyDepth": "BODY-dybde",
  "metrics.serverBodyDepthSequential": "sekv.",
  "metrics.serverLatencyBand.good": "god",
  "metrics.serverLatencyBand.moderate": "middels",
  "metrics.serverLatencyBand.slow": "treg",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 t",
  "metrics.range6h": "6 t",
  "metrics.range24h": "24 t",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Nedlastingsgjennomstrømning",
  "metrics.downloadThroughputDesc":
    "Bytestrøm per sekund utledet fra de lagrede tellerne for nedlasting, dekoding og skriving.",
  "metrics.segmentsChart": "Segmenter",
  "metrics.segmentsDesc":
    "Hvor raskt pipelinen laster ned, dekoder, skriver, prøver på nytt og gir opp segmenter.",
  "metrics.errorsChart": "Feil",
  "metrics.errorsDesc":
    "Feilrater utledet fra tellerne, som avslører hull i artikler, dekodingsfeil og CRC-problemer.",
  "metrics.downloadSpeedChart": "Nedlastingshastighet",
  "metrics.downloadSpeedDesc":
    "Rå målt nedlastingshastighet, slik pipelinens direkte måleeksportør rapporterer den.",
  "metrics.queueDepthsChart": "Kødybder",
  "metrics.queueDepthsDesc":
    "Opphopning i køene for nedlasting, dekoding, skriving og gjenoppretting.",
  "metrics.activeWorkersChart": "Aktive workers",
  "metrics.activeWorkersDesc":
    "Gjeldende belastning på workers for verifisering, reparasjon og utpakking.",
  "metrics.writeBufferChart": "Skrivebuffer",
  "metrics.writeBufferDesc":
    "Bufrede byte og antall bufrede segmenter som venter på å bli skrevet til disk.",
  "metrics.throughputRatesChart": "Gjennomstrømningsrater",
  "metrics.throughputRatesDesc":
    "Gjeldende artikler per sekund ved siden av dekodingsgjennomstrømningen, for en rask kontroll av tempoet.",

  // API Keys
  "action.save": "Lagre",

  // Duplicate handling
  "upload.forceDesc":
    "Godta denne innsendingen til tross for regelen for semantiske duplikater og duplikater etter artikkelfingeravtrykk. Idempotenskonflikter gjelder fortsatt.",
  ...nextNb,
};

export default nb;
