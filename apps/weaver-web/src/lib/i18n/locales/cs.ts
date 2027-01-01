// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextCs } from "../../../next/i18n/cs.ts";

const cs: LocaleDictionary = {
  "settings.networking": "Síť",
  "settings.networkOverview": "Přehled",
  "settings.networkEgress": "Výstup",
  "settings.networkRoutes": "Trasy",
  "settings.proxies": "Proxy",

  // Navigation
  "nav.settings": "Nastavení",
  "nav.sponsor": "Podpořit",
  // In-application upgrade
  "applicationUpgrade.title": "Aktualizace aplikace",
  "applicationUpgrade.upToDate": "Weaver v{{version}} je aktuální.",
  "applicationUpgrade.available": "Je k dispozici Weaver v{{version}}.",
  "applicationUpgrade.install": "Nainstalovat v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver nemůže tuto instalaci aktualizovat v aplikaci ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "aktualizace v aplikaci jsou vypnuté",
  "applicationUpgrade.eligibility.managed_by_docker": "běží v Dockeru",
  "applicationUpgrade.eligibility.managed_by_homebrew": "spravuje ji Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "spravuje ji dohledový program systému Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "spravuje ji WinGet",
  "applicationUpgrade.eligibility.eligible": "lze ji aktualizovat",
  "applicationUpgrade.eligibility.unsupported_layout":
    "rozložení její složky není podporováno",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "do její složky nelze zapisovat",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS spouští aplikaci z dočasné kopie",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "aplikace je na svazku jen pro čtení",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "aplikace nebyla spuštěna ze své ikony v řádku nabídek",
  "applicationUpgrade.failed": "Aktualizace na v{{version}} selhala: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub je dočasně nedostupný. Zkuste aktualizaci znovu později.",
  "applicationUpgrade.completed": "Aktualizováno na v{{version}}.",
  "applicationUpgrade.phase.checking": "Kontrola vydání…",
  "applicationUpgrade.phase.downloading": "Stahování v{{version}}…",
  "applicationUpgrade.phase.verifying": "Ověřování stažených dat…",
  "applicationUpgrade.phase.staging": "Rozbalování aktualizace…",
  "applicationUpgrade.phase.applying": "Instalace v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Čeká se na oprávnění k instalaci…",
  "applicationUpgrade.phase.restarting": "Restartování Weaveru…",
  "applicationUpgrade.phase.reboot_required":
    "Pro dokončení aktualizace restartujte tento počítač.",
  "update.newVersionAria":
    "Otevřít Weaver v{{version}} na GitHubu v nové kartě",

  // System information
  "systemInfo.diagnosticsFailed":
    "Diagnostický balíček se nepodařilo vytvořit.",

  // Status labels
  "status.queued": "Ve frontě",
  "status.downloading": "Stahování",
  "status.fetchingMetadata": "Načítání metadat",
  "status.checkingFiles": "Kontrola souborů",
  "status.seeding": "Seedování",
  "status.stalled": "Zaseknuto",
  "status.propagating": "Čeká na šíření",
  "status.fetchingRepairData": "Stahování dat pro opravu",
  "status.verifying": "Ověřování",
  "status.repairing": "Oprava",
  "status.extracting": "Rozbalování",
  "status.postProcessing": "Následné zpracování",
  "status.awaitingQueueScripts": "Čeká na skripty fronty",
  "status.moving": "Přesouvání",
  "status.sending": "Odesílání do sdílené složky",
  "status.complete": "Dokončeno",
  "status.failed": "Selhalo",
  "status.paused": "Pozastaveno",
  "status.finalizing": "Dokončování",
  "status.cancelled": "Zrušeno",
  "phase.downloading": "Stahování",
  "phase.repairing": "Oprava",
  "phase.extracting": "Rozbalování",
  "phase.moving": "Přesouvání",
  "phase.sending": "Odesílání do sdílené složky",

  // Actions
  "action.pause": "Pozastavit",
  "action.resume": "Obnovit",
  "action.cancel": "Zrušit",
  "action.apply": "Použít",
  "action.delete": "Smazat",
  "action.refresh": "Aktualizovat",
  "action.previous": "Předchozí",
  "action.next": "Další",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Tato stahování budou zastavena a nebude možné je obnovit.",
  "bulk.selected": "Vybráno: {{count}}",

  // Upload page
  "upload.noCategory": "Bez kategorie",
  "upload.priorityLow": "Nízká",
  "upload.priorityNormal": "Normální",
  "upload.priorityHigh": "Vysoká",
  "upload.removeFile": "Odebrat soubor",
  "upload.rejected": "Server nahrání odmítl.",
  "upload.stageExpired":
    "Platnost připraveného nahrání vypršela. Přidejte soubor znovu.",

  // Jobs page
  "jobs.egressQuotaBadge": "Kvóta výstupu",
  "jobs.egressQuotaEta": "Do {{resetAt}}",
  "jobs.serverQuotaBadge": "Kvóta serveru",
  "jobs.serverQuotaEta": "Čeká se na kvótu serveru",
  "jobs.speedTestBadge": "Testování",
  "jobs.wifiBadge": "Bez Wi-Fi",

  // Table headers
  "table.name": "Název",
  "table.status": "Stav",
  "table.priority": "Priorita",
  "table.progress": "Průběh",
  "table.size": "Velikost",

  // Timeline
  "timeline.finalizingDownload": "Dokončování stahování",
  "timeline.totalDuration": "Celkem",

  // Settings page
  "settings.unlimited": "Neomezeně",

  // History page
  "history.filterAll": "Vše",
  "table.category": "Kategorie",
  "table.rowsPerPage": "Řádků na stránku",

  // Servers page
  "servers.password": "Heslo",

  // Categories
  "categories.title": "Kategorie",

  // General settings
  "settings.saving": "Ukládání…",

  // Metrics labels
  "metrics.downloaded": "Staženo",
  "metrics.decoded": "Dekódováno",
  "metrics.committed": "Zapsáno",
  "metrics.downloadSpeed": "Rychlost stahování",
  "metrics.downloadQueue": "Fronta stahování",
  "metrics.decodePending": "Čeká na dekódování",
  "metrics.commitPending": "Čeká na zápis",
  "metrics.writeBufferedBytes": "Bajty ve vyrovnávací paměti zápisu",
  "metrics.writeBufferedSegments": "Segmenty ve vyrovnávací paměti zápisu",
  "metrics.segmentsDownloaded": "Stažené segmenty",
  "metrics.segmentsDecoded": "Dekódované segmenty",
  "metrics.segmentsCommitted": "Zapsané segmenty",
  "metrics.articlesNotFound": "Nenalezené články",
  "metrics.decodeErrors": "Chyby dekódování",
  "metrics.crcErrors": "Chyby CRC",
  "metrics.recoveryQueue": "Fronta obnovy",
  "metrics.articlesPerSec": "Články / s",
  "metrics.decodeRate": "Rychlost dekódování",
  "metrics.verifyActive": "Aktivní ověřování",
  "metrics.repairActive": "Aktivní opravy",
  "metrics.extractActive": "Aktivní rozbalování",
  "metrics.segmentsRetried": "Opakované segmenty",
  "metrics.failedPermanent": "Trvale selhalo",
  "metrics.serverBodyDepth": "Hloubka BODY",
  "metrics.serverBodyDepthSequential": "sekv.",
  "metrics.serverLatencyBand.good": "dobrá",
  "metrics.serverLatencyBand.moderate": "střední",
  "metrics.serverLatencyBand.slow": "pomalá",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Propustnost stahování",
  "metrics.downloadThroughputDesc":
    "Tok bajtů za sekundu odvozený z uložených čítačů stahování, dekódování a zápisu.",
  "metrics.segmentsChart": "Segmenty",
  "metrics.segmentsDesc":
    "Jak rychle řetězec zpracování stahuje, dekóduje, zapisuje, opakuje a ztrácí segmenty.",
  "metrics.errorsChart": "Chyby",
  "metrics.errorsDesc":
    "Míry selhání odvozené z čítačů, které odhalují chybějící články, selhání dekódování a potíže s CRC.",
  "metrics.downloadSpeedChart": "Rychlost stahování",
  "metrics.downloadSpeedDesc":
    "Nezpracovaná vzorkovaná rychlost stahování, jak ji hlásí exportér živých metrik řetězce zpracování.",
  "metrics.queueDepthsChart": "Hloubky front",
  "metrics.queueDepthsDesc":
    "Růst nevyřízené práce ve fázích stahování, dekódování, zápisu a obnovy.",
  "metrics.activeWorkersChart": "Aktivní vlákna",
  "metrics.activeWorkersDesc":
    "Živé vytížení vláken ve fázích ověřování, opravy a rozbalování.",
  "metrics.writeBufferChart": "Vyrovnávací paměť zápisu",
  "metrics.writeBufferDesc":
    "Bajty a počty segmentů ve vyrovnávací paměti, které čekají na zápis na disk.",
  "metrics.throughputRatesChart": "Míry propustnosti",
  "metrics.throughputRatesDesc":
    "Aktuální počet článků za sekundu vedle propustnosti dekódování pro rychlou kontrolu tempa.",

  // API Keys
  "action.save": "Uložit",

  // Duplicate handling
  "upload.forceDesc":
    "Přijmout toto odeslání navzdory pravidlům pro duplikáty podle obsahu a otisků článků. Konflikty idempotence platí i nadále.",
  ...nextCs,
};

export default cs;
