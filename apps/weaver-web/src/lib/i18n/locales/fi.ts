// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextFi } from "../../../next/i18n/fi.ts";

const fi: LocaleDictionary = {
  "settings.networking": "Verkko",
  "settings.networkOverview": "Yleiskatsaus",
  "settings.networkEgress": "Lähtöpisteet",
  "settings.networkRoutes": "Reitit",
  "settings.proxies": "Välityspalvelimet",

  // Navigation
  "nav.settings": "Asetukset",
  "nav.sponsor": "Tue",
  // In-application upgrade
  "applicationUpgrade.title": "Sovelluksen päivitys",
  "applicationUpgrade.upToDate": "Weaver v{{version}} on ajan tasalla.",
  "applicationUpgrade.available": "Weaver v{{version}} on saatavilla.",
  "applicationUpgrade.install": "Asenna v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver ei voi päivittää tätä asennusta sovelluksen sisältä ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "sovelluksen sisäiset päivitykset on poistettu käytöstä",
  "applicationUpgrade.eligibility.managed_by_docker": "se toimii Dockerissa",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "sitä hallitsee Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "sitä hallitsee Windowsin valvontaohjelma",
  "applicationUpgrade.eligibility.managed_by_winget": "sitä hallitsee WinGet",
  "applicationUpgrade.eligibility.eligible": "sen voi päivittää",
  "applicationUpgrade.eligibility.unsupported_layout":
    "sen kansiorakennetta ei tueta",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "sen kansioon ei voi kirjoittaa",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS suorittaa sovellusta väliaikaisesta kopiosta",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "sovellus on vain luku -tilassa olevalla taltiolla",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "sovellusta ei käynnistetty valikkorivin kuvakkeesta",
  "applicationUpgrade.failed":
    "Päivitys versioon v{{version}} epäonnistui: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub ei ole tilapäisesti käytettävissä. Yritä päivittää myöhemmin uudelleen.",
  "applicationUpgrade.completed": "Päivitetty versioon v{{version}}.",
  "applicationUpgrade.phase.checking": "Tarkistetaan julkaisua…",
  "applicationUpgrade.phase.downloading": "Ladataan v{{version}}…",
  "applicationUpgrade.phase.verifying": "Tarkistetaan latausta…",
  "applicationUpgrade.phase.staging": "Puretaan päivitystä…",
  "applicationUpgrade.phase.applying": "Asennetaan v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation": "Odotetaan asennuslupaa…",
  "applicationUpgrade.phase.restarting": "Käynnistetään Weaver uudelleen…",
  "applicationUpgrade.phase.reboot_required":
    "Viimeistele päivitys käynnistämällä tämä tietokone uudelleen.",
  "update.newVersionAria":
    "Avaa Weaver v{{version}} GitHubissa uudessa välilehdessä",

  // System information
  "systemInfo.diagnosticsFailed": "Diagnostiikkapakettia ei voitu luoda.",

  // Status labels
  "status.queued": "Jonossa",
  "status.downloading": "Ladataan",
  "status.fetchingMetadata": "Noudetaan metatietoja",
  "status.checkingFiles": "Tarkistetaan tiedostoja",
  "status.seeding": "Jaetaan",
  "status.stalled": "Pysähtynyt",
  "status.propagating": "Odottaa levitystä",
  "status.fetchingRepairData": "Noudetaan korjaustietoja",
  "status.verifying": "Tarkistetaan",
  "status.repairing": "Korjataan",
  "status.extracting": "Puretaan",
  "status.postProcessing": "Jälkikäsittely",
  "status.awaitingQueueScripts": "Odotetaan jonoskriptejä",
  "status.moving": "Siirretään",
  "status.sending": "Lähetetään jakoon",
  "status.complete": "Valmis",
  "status.failed": "Epäonnistui",
  "status.paused": "Keskeytetty",
  "status.finalizing": "Viimeistellään",
  "status.cancelled": "Peruttu",
  "phase.downloading": "Lataus",
  "phase.repairing": "Korjaus",
  "phase.extracting": "Purku",
  "phase.moving": "Siirto",
  "phase.sending": "Lähetetään jakoon",

  // Actions
  "action.pause": "Keskeytä",
  "action.resume": "Jatka",
  "action.cancel": "Peruuta",
  "action.apply": "Käytä",
  "action.delete": "Poista",
  "action.refresh": "Päivitä",
  "action.previous": "Edellinen",
  "action.next": "Seuraava",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Nämä lataukset pysäytetään, eikä niitä voi jatkaa.",
  "bulk.selected": "Valittuna {{count}}",

  // Upload page
  "upload.noCategory": "Ei kategoriaa",
  "upload.priorityLow": "Matala",
  "upload.priorityNormal": "Normaali",
  "upload.priorityHigh": "Korkea",
  "upload.removeFile": "Poista tiedosto",
  "upload.rejected": "Palvelin hylkäsi lähetyksen.",
  "upload.stageExpired":
    "Valmisteltu lähetys vanhentui. Lisää tiedosto uudelleen.",

  // Jobs page
  "jobs.egressQuotaBadge": "Lähtöpisteen kiintiö",
  "jobs.egressQuotaEta": "{{resetAt}} asti",
  "jobs.serverQuotaBadge": "Palvelimen kiintiö",
  "jobs.serverQuotaEta": "Odotetaan palvelimen kiintiötä",
  "jobs.speedTestBadge": "Testataan",
  "jobs.wifiBadge": "Ei Wi-Fiä",

  // Table headers
  "table.name": "Nimi",
  "table.status": "Tila",
  "table.priority": "Prioriteetti",
  "table.progress": "Edistyminen",
  "table.size": "Koko",

  // Timeline
  "timeline.finalizingDownload": "Latauksen viimeistely",
  "timeline.totalDuration": "Yhteensä",

  // Settings page
  "settings.unlimited": "Rajoittamaton",

  // History page
  "history.filterAll": "Kaikki",
  "table.category": "Kategoria",
  "table.rowsPerPage": "Rivejä sivulla",

  // Servers page
  "servers.password": "Salasana",

  // Categories
  "categories.title": "Kategoriat",

  // General settings
  "settings.saving": "Tallennetaan…",

  // Metrics labels
  "metrics.downloaded": "Ladattu",
  "metrics.decoded": "Dekoodattu",
  "metrics.committed": "Kirjoitettu",
  "metrics.downloadSpeed": "Latausnopeus",
  "metrics.downloadQueue": "Latausjono",
  "metrics.decodePending": "Odottaa dekoodausta",
  "metrics.commitPending": "Odottaa kirjoitusta",
  "metrics.writeBufferedBytes": "Kirjoituspuskurin tavut",
  "metrics.writeBufferedSegments": "Kirjoituspuskurin segmentit",
  "metrics.segmentsDownloaded": "Ladatut segmentit",
  "metrics.segmentsDecoded": "Dekoodatut segmentit",
  "metrics.segmentsCommitted": "Kirjoitetut segmentit",
  "metrics.articlesNotFound": "Puuttuvat artikkelit",
  "metrics.decodeErrors": "Dekoodausvirheet",
  "metrics.crcErrors": "CRC-virheet",
  "metrics.recoveryQueue": "Korjausjono",
  "metrics.articlesPerSec": "Artikkelia / s",
  "metrics.decodeRate": "Dekoodausnopeus",
  "metrics.verifyActive": "Tarkistuksia käynnissä",
  "metrics.repairActive": "Korjauksia käynnissä",
  "metrics.extractActive": "Purkuja käynnissä",
  "metrics.segmentsRetried": "Uudelleen yritetyt segmentit",
  "metrics.failedPermanent": "Pysyvästi epäonnistuneet",
  "metrics.serverBodyDepth": "BODY-syvyys",
  "metrics.serverBodyDepthSequential": "peräk.",
  "metrics.serverLatencyBand.good": "hyvä",
  "metrics.serverLatencyBand.moderate": "kohtalainen",
  "metrics.serverLatencyBand.slow": "hidas",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 vrk",
  "metrics.range30d": "30 vrk",
  "metrics.downloadThroughputChart": "Latauksen siirtonopeus",
  "metrics.downloadThroughputDesc":
    "Sekuntikohtainen tavuvirta, laskettu tallennetuista lataus-, dekoodaus- ja kirjoituslaskureista.",
  "metrics.segmentsChart": "Segmentit",
  "metrics.segmentsDesc":
    "Kuinka nopeasti käsittelyketju lataa, dekoodaa, kirjoittaa, yrittää uudelleen ja hylkää segmenttejä.",
  "metrics.errorsChart": "Virheet",
  "metrics.errorsDesc":
    "Laskureista johdetut virhetiheydet, jotka paljastavat artikkeliaukot, dekoodausvirheet ja CRC-ongelmat.",
  "metrics.downloadSpeedChart": "Latausnopeus",
  "metrics.downloadSpeedDesc":
    "Raaka näytteistetty latausnopeus käsittelyketjun reaaliaikaisen mittarien viejän ilmoittamana.",
  "metrics.queueDepthsChart": "Jonojen syvyydet",
  "metrics.queueDepthsDesc":
    "Jonon kasvu lataus-, dekoodaus-, kirjoitus- ja korjausvaiheissa.",
  "metrics.activeWorkersChart": "Aktiiviset työprosessit",
  "metrics.activeWorkersDesc":
    "Työprosessien kuormitus tarkistus-, korjaus- ja purkuvaiheissa.",
  "metrics.writeBufferChart": "Kirjoituspuskuri",
  "metrics.writeBufferDesc":
    "Puskuroidut tavut ja segmentit, jotka odottavat levylle kirjoitusta.",
  "metrics.throughputRatesChart": "Siirtonopeudet",
  "metrics.throughputRatesDesc":
    "Artikkelit sekunnissa nyt ja dekoodauksen siirtonopeus rinnakkain tahdin nopeaa tarkistusta varten.",

  // API Keys
  "action.save": "Tallenna",

  // Duplicate handling
  "upload.forceDesc":
    "Hyväksy tämä lähetys sisällön ja artikkelisormenjäljen kaksoiskappalekäytännöstä huolimatta. Idempotenssiristiriidat ovat yhä voimassa.",
  ...nextFi,
};

export default fi;
