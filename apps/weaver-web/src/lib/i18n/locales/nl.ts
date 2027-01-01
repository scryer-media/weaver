// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextNl } from "../../../next/i18n/nl.ts";

const nl: LocaleDictionary = {
  "settings.networking": "Netwerk",
  "settings.networkOverview": "Overzicht",
  "settings.networkEgress": "Uitgang",
  "settings.networkRoutes": "Routes",
  "settings.proxies": "Proxy's",

  // Navigation
  "nav.settings": "Instellingen",
  "nav.sponsor": "Sponsoren",
  // In-application upgrade
  "applicationUpgrade.title": "Applicatie-update",
  "applicationUpgrade.upToDate": "Weaver v{{version}} is up-to-date.",
  "applicationUpgrade.available": "Weaver v{{version}} is beschikbaar.",
  "applicationUpgrade.install": "v{{version}} installeren",
  "applicationUpgrade.notEligible":
    "Weaver kan deze installatie niet vanuit de app bijwerken ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "updates in de app staan uit",
  "applicationUpgrade.eligibility.managed_by_docker": "ze draait in Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "ze wordt beheerd door Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "een Windows-supervisor beheert haar",
  "applicationUpgrade.eligibility.managed_by_winget":
    "ze wordt beheerd door WinGet",
  "applicationUpgrade.eligibility.eligible": "ze kan worden bijgewerkt",
  "applicationUpgrade.eligibility.unsupported_layout":
    "de mapindeling wordt niet ondersteund",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "de map is niet beschrijfbaar",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS voert de app uit vanaf een tijdelijke kopie",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "de app staat op een alleen-lezen volume",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "de app is niet gestart via het menubalkpictogram",
  "applicationUpgrade.failed":
    "De update naar v{{version}} is mislukt: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub is tijdelijk niet beschikbaar. Probeer later opnieuw bij te werken.",
  "applicationUpgrade.completed": "Bijgewerkt naar v{{version}}.",
  "applicationUpgrade.phase.checking": "De release controleren…",
  "applicationUpgrade.phase.downloading": "v{{version}} downloaden…",
  "applicationUpgrade.phase.verifying": "De download verifiëren…",
  "applicationUpgrade.phase.staging": "De update uitpakken…",
  "applicationUpgrade.phase.applying": "v{{version}} installeren…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Wachten op toestemming om te installeren…",
  "applicationUpgrade.phase.restarting": "Weaver opnieuw starten…",
  "applicationUpgrade.phase.reboot_required":
    "Start deze computer opnieuw op om het bijwerken af te ronden.",
  "update.newVersionAria":
    "Weaver v{{version}} op GitHub openen in een nieuw tabblad",

  // System information
  "systemInfo.diagnosticsFailed":
    "Het diagnosepakket kon niet worden aangemaakt.",

  // Status labels
  "status.queued": "In wachtrij",
  "status.downloading": "Downloaden",
  "status.fetchingMetadata": "Metadata ophalen",
  "status.checkingFiles": "Bestanden controleren",
  "status.seeding": "Seeden",
  "status.stalled": "Vastgelopen",
  "status.propagating": "Wachten op verspreiding",
  "status.fetchingRepairData": "Herstelgegevens ophalen",
  "status.verifying": "Verifiëren",
  "status.repairing": "Repareren",
  "status.extracting": "Uitpakken",
  "status.postProcessing": "Nabewerking",
  "status.awaitingQueueScripts": "Wachten op wachtrijscripts",
  "status.moving": "Verplaatsen",
  "status.sending": "Verzenden naar share",
  "status.complete": "Voltooid",
  "status.failed": "Mislukt",
  "status.paused": "Gepauzeerd",
  "status.finalizing": "Afronden",
  "status.cancelled": "Geannuleerd",
  "phase.downloading": "Downloaden",
  "phase.repairing": "Repareren",
  "phase.extracting": "Uitpakken",
  "phase.moving": "Verplaatsen",
  "phase.sending": "Verzenden naar share",

  // Actions
  "action.pause": "Pauzeren",
  "action.resume": "Hervatten",
  "action.cancel": "Annuleren",
  "action.apply": "Toepassen",
  "action.delete": "Verwijderen",
  "action.refresh": "Vernieuwen",
  "action.previous": "Vorige",
  "action.next": "Volgende",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Deze downloads worden gestopt en kunnen niet worden hervat.",
  "bulk.selected": "{{count}} geselecteerd",

  // Upload page
  "upload.noCategory": "Geen categorie",
  "upload.priorityLow": "Laag",
  "upload.priorityNormal": "Normaal",
  "upload.priorityHigh": "Hoog",
  "upload.removeFile": "Bestand verwijderen",
  "upload.rejected": "De upload is door de server geweigerd.",
  "upload.stageExpired":
    "Klaargezette upload is verlopen. Voeg het bestand opnieuw toe.",

  // Jobs page
  "jobs.egressQuotaBadge": "Uitgangsquotum",
  "jobs.egressQuotaEta": "Tot {{resetAt}}",
  "jobs.serverQuotaBadge": "Serverquotum",
  "jobs.serverQuotaEta": "Wachten op serverquotum",
  "jobs.speedTestBadge": "Testen",
  "jobs.wifiBadge": "Geen wifi",

  // Table headers
  "table.name": "Naam",
  "table.status": "Status",
  "table.priority": "Prioriteit",
  "table.progress": "Voortgang",
  "table.size": "Grootte",

  // Timeline
  "timeline.finalizingDownload": "Download afronden",
  "timeline.totalDuration": "Totaal",

  // Settings page
  "settings.unlimited": "Onbeperkt",

  // History page
  "history.filterAll": "Alle",
  "table.category": "Categorie",
  "table.rowsPerPage": "Rijen per pagina",

  // Servers page
  "servers.password": "Wachtwoord",

  // Categories
  "categories.title": "Categorieën",

  // General settings
  "settings.saving": "Opslaan…",

  // Metrics labels
  "metrics.downloaded": "Gedownload",
  "metrics.decoded": "Gedecodeerd",
  "metrics.committed": "Weggeschreven",
  "metrics.downloadSpeed": "Downloadsnelheid",
  "metrics.downloadQueue": "Downloadwachtrij",
  "metrics.decodePending": "Wacht op decoderen",
  "metrics.commitPending": "Wacht op wegschrijven",
  "metrics.writeBufferedBytes": "Gebufferde bytes voor schrijven",
  "metrics.writeBufferedSegments": "Gebufferde segmenten voor schrijven",
  "metrics.segmentsDownloaded": "Segmenten gedownload",
  "metrics.segmentsDecoded": "Segmenten gedecodeerd",
  "metrics.segmentsCommitted": "Segmenten weggeschreven",
  "metrics.articlesNotFound": "Artikelen niet gevonden",
  "metrics.decodeErrors": "Decodeerfouten",
  "metrics.crcErrors": "CRC-fouten",
  "metrics.recoveryQueue": "Herstelwachtrij",
  "metrics.articlesPerSec": "Artikelen / sec",
  "metrics.decodeRate": "Decodeersnelheid",
  "metrics.verifyActive": "Verificatie actief",
  "metrics.repairActive": "Reparatie actief",
  "metrics.extractActive": "Uitpakken actief",
  "metrics.segmentsRetried": "Segmenten opnieuw geprobeerd",
  "metrics.failedPermanent": "Definitief mislukt",
  "metrics.serverBodyDepth": "BODY-diepte",
  "metrics.serverBodyDepthSequential": "seq",
  "metrics.serverLatencyBand.good": "goed",
  "metrics.serverLatencyBand.moderate": "matig",
  "metrics.serverLatencyBand.slow": "traag",
  "metrics.range10m": "10m",
  "metrics.range1h": "1u",
  "metrics.range6h": "6u",
  "metrics.range24h": "24u",
  "metrics.range7d": "7d",
  "metrics.range30d": "30d",
  "metrics.downloadThroughputChart": "Downloaddoorvoer",
  "metrics.downloadThroughputDesc":
    "Bytestroom per seconde, afgeleid van de opgeslagen tellers voor downloaden, decoderen en wegschrijven.",
  "metrics.segmentsChart": "Segmenten",
  "metrics.segmentsDesc":
    "Hoe snel de pijplijn segmenten downloadt, decodeert, wegschrijft, opnieuw probeert en laat mislukken.",
  "metrics.errorsChart": "Fouten",
  "metrics.errorsDesc":
    "Foutpercentages uit tellers die ontbrekende artikelen, decodeerfouten en CRC-problemen zichtbaar maken.",
  "metrics.downloadSpeedChart": "Downloadsnelheid",
  "metrics.downloadSpeedDesc":
    "Ruwe gemeten downloadsnelheid zoals gemeld door de live metriekexporter van de pijplijn.",
  "metrics.queueDepthsChart": "Wachtrijdiepte",
  "metrics.queueDepthsDesc":
    "Groei van de achterstand bij downloaden, decoderen, wegschrijven en herstel.",
  "metrics.activeWorkersChart": "Actieve workers",
  "metrics.activeWorkersDesc":
    "Huidige belasting van workers bij verificatie, reparatie en uitpakken.",
  "metrics.writeBufferChart": "Schrijfbuffer",
  "metrics.writeBufferDesc":
    "Gebufferde bytes en aantallen gebufferde segmenten die wachten om naar schijf te gaan.",
  "metrics.throughputRatesChart": "Doorvoersnelheden",
  "metrics.throughputRatesDesc":
    "Huidige artikelen per seconde naast de decodeerdoorvoer, om snel het tempo te controleren.",

  // API Keys
  "action.save": "Opslaan",

  // Duplicate handling
  "upload.forceDesc":
    "Deze inzending accepteren ondanks het duplicatenbeleid voor inhoud en artikelvingerafdrukken. Conflicten door idempotentie gelden nog steeds.",
  ...nextNl,
};

export default nl;
