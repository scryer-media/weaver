// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextHu } from "../../../next/i18n/hu.ts";

const hu: LocaleDictionary = {
  "settings.networking": "Hálózat",
  "settings.networkOverview": "Áttekintés",
  "settings.networkEgress": "Kimenő forgalom",
  "settings.networkRoutes": "Útvonalak",
  "settings.proxies": "Proxyk",

  // Navigation
  "nav.settings": "Beállítások",
  "nav.sponsor": "Támogatás",
  // In-application upgrade
  "applicationUpgrade.title": "Alkalmazásfrissítés",
  "applicationUpgrade.upToDate": "A Weaver v{{version}} naprakész.",
  "applicationUpgrade.available": "Elérhető a Weaver v{{version}}.",
  "applicationUpgrade.install": "A v{{version}} telepítése",
  "applicationUpgrade.notEligible":
    "A Weaver nem tudja az alkalmazáson belül frissíteni ezt a telepítést ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "az alkalmazáson belüli frissítések ki vannak kapcsolva",
  "applicationUpgrade.eligibility.managed_by_docker": "Dockerben fut",
  "applicationUpgrade.eligibility.managed_by_homebrew": "a Homebrew kezeli",
  "applicationUpgrade.eligibility.windows_supervised":
    "egy Windows-felügyelő kezeli",
  "applicationUpgrade.eligibility.managed_by_winget": "a WinGet kezeli",
  "applicationUpgrade.eligibility.eligible": "frissíthető",
  "applicationUpgrade.eligibility.unsupported_layout":
    "a mappaszerkezete nem támogatott",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "a mappája nem írható",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "a macOS ideiglenes másolatból futtatja az alkalmazást",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "az alkalmazás csak olvasható köteten van",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "az alkalmazást nem a menüsori ikonjáról indították",
  "applicationUpgrade.failed":
    "A v{{version}} verzióra való frissítés sikertelen: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "A GitHub átmenetileg nem érhető el. Próbálja újra a frissítést később.",
  "applicationUpgrade.completed": "Frissítve a v{{version}} verzióra.",
  "applicationUpgrade.phase.checking": "A kiadás ellenőrzése…",
  "applicationUpgrade.phase.downloading": "A v{{version}} letöltése…",
  "applicationUpgrade.phase.verifying": "A letöltés ellenőrzése…",
  "applicationUpgrade.phase.staging": "A frissítés kicsomagolása…",
  "applicationUpgrade.phase.applying": "A v{{version}} telepítése…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Várakozás a telepítési engedélyre…",
  "applicationUpgrade.phase.restarting": "A Weaver újraindítása…",
  "applicationUpgrade.phase.reboot_required":
    "A frissítés befejezéséhez indítsa újra ezt a számítógépet.",
  "update.newVersionAria":
    "A Weaver v{{version}} megnyitása a GitHubon új lapon",

  // System information
  "systemInfo.diagnosticsFailed":
    "A diagnosztikai csomagot nem sikerült létrehozni.",

  // Status labels
  "status.queued": "Sorban áll",
  "status.downloading": "Letöltés",
  "status.fetchingMetadata": "Metaadatok lekérése",
  "status.checkingFiles": "Fájlok ellenőrzése",
  "status.seeding": "Seedelés",
  "status.stalled": "Elakadt",
  "status.propagating": "Terjedésre vár",
  "status.fetchingRepairData": "Javítási adatok lekérése",
  "status.verifying": "Ellenőrzés",
  "status.repairing": "Javítás",
  "status.extracting": "Kicsomagolás",
  "status.postProcessing": "Utófeldolgozás",
  "status.awaitingQueueScripts": "Várakozás a sorszkriptekre",
  "status.moving": "Áthelyezés",
  "status.sending": "Küldés a megosztásra",
  "status.complete": "Kész",
  "status.failed": "Sikertelen",
  "status.paused": "Szüneteltetve",
  "status.finalizing": "Befejezés",
  "status.cancelled": "Megszakítva",
  "phase.downloading": "Letöltés",
  "phase.repairing": "Javítás",
  "phase.extracting": "Kicsomagolás",
  "phase.moving": "Áthelyezés",
  "phase.sending": "Küldés a megosztásra",

  // Actions
  "action.pause": "Szüneteltetés",
  "action.resume": "Folytatás",
  "action.cancel": "Megszakítás",
  "action.apply": "Alkalmazás",
  "action.delete": "Törlés",
  "action.refresh": "Frissítés",
  "action.previous": "Előző",
  "action.next": "Következő",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Ezek a letöltések leállnak, és nem folytathatók.",
  "bulk.selected": "{{count}} kijelölve",

  // Upload page
  "upload.noCategory": "Nincs kategória",
  "upload.priorityLow": "Alacsony",
  "upload.priorityNormal": "Normál",
  "upload.priorityHigh": "Magas",
  "upload.removeFile": "Fájl eltávolítása",
  "upload.rejected": "A szerver elutasította a feltöltést.",
  "upload.stageExpired":
    "Az előkészített feltöltés lejárt. Adja hozzá újra a fájlt.",

  // Jobs page
  "jobs.egressQuotaBadge": "Kimenő kvóta",
  "jobs.egressQuotaEta": "Nullázás: {{resetAt}}",
  "jobs.serverQuotaBadge": "Szerverkvóta",
  "jobs.serverQuotaEta": "Várakozás a szerverkvótára",
  "jobs.speedTestBadge": "Tesztelés",
  "jobs.wifiBadge": "Nincs Wi-Fi",

  // Table headers
  "table.name": "Név",
  "table.status": "Állapot",
  "table.priority": "Prioritás",
  "table.progress": "Készültség",
  "table.size": "Méret",

  // Timeline
  "timeline.finalizingDownload": "Letöltés befejezése",
  "timeline.totalDuration": "Összesen",

  // Settings page
  "settings.unlimited": "Korlátlan",

  // History page
  "history.filterAll": "Összes",
  "table.category": "Kategória",
  "table.rowsPerPage": "Sorok oldalanként",

  // Servers page
  "servers.password": "Jelszó",

  // Categories
  "categories.title": "Kategóriák",

  // General settings
  "settings.saving": "Mentés…",

  // Metrics labels
  "metrics.downloaded": "Letöltve",
  "metrics.decoded": "Dekódolva",
  "metrics.committed": "Lemezre írva",
  "metrics.downloadSpeed": "Letöltési sebesség",
  "metrics.downloadQueue": "Letöltési sor",
  "metrics.decodePending": "Dekódolásra vár",
  "metrics.commitPending": "Lemezre írásra vár",
  "metrics.writeBufferedBytes": "Írási pufferben lévő bájtok",
  "metrics.writeBufferedSegments": "Írási pufferben lévő szegmensek",
  "metrics.segmentsDownloaded": "Letöltött szegmensek",
  "metrics.segmentsDecoded": "Dekódolt szegmensek",
  "metrics.segmentsCommitted": "Lemezre írt szegmensek",
  "metrics.articlesNotFound": "Nem található cikkek",
  "metrics.decodeErrors": "Dekódolási hibák",
  "metrics.crcErrors": "CRC-hibák",
  "metrics.recoveryQueue": "Helyreállítási sor",
  "metrics.articlesPerSec": "Cikk / mp",
  "metrics.decodeRate": "Dekódolási sebesség",
  "metrics.verifyActive": "Aktív ellenőrzés",
  "metrics.repairActive": "Aktív javítás",
  "metrics.extractActive": "Aktív kicsomagolás",
  "metrics.segmentsRetried": "Újrapróbált szegmensek",
  "metrics.failedPermanent": "Véglegesen sikertelen",
  "metrics.serverBodyDepth": "BODY-mélység",
  "metrics.serverBodyDepthSequential": "soros",
  "metrics.serverLatencyBand.good": "jó",
  "metrics.serverLatencyBand.moderate": "közepes",
  "metrics.serverLatencyBand.slow": "lassú",
  "metrics.range10m": "10 p",
  "metrics.range1h": "1 ó",
  "metrics.range6h": "6 ó",
  "metrics.range24h": "24 ó",
  "metrics.range7d": "7 n",
  "metrics.range30d": "30 n",
  "metrics.downloadThroughputChart": "Letöltési átviteli sebesség",
  "metrics.downloadThroughputDesc":
    "Másodpercenkénti bájtforgalom a tárolt letöltési, dekódolási és lemezre írási számlálókból számítva.",
  "metrics.segmentsChart": "Szegmensek",
  "metrics.segmentsDesc":
    "Milyen gyorsan tölti le, dekódolja, írja lemezre, próbálja újra és hagyja el sikertelenül a szegmenseket a feldolgozási lánc.",
  "metrics.errorsChart": "Hibák",
  "metrics.errorsDesc":
    "Számlálókból számított hibaarányok, amelyek megmutatják a hiányzó cikkeket, a dekódolási hibákat és a CRC-problémákat.",
  "metrics.downloadSpeedChart": "Letöltési sebesség",
  "metrics.downloadSpeedDesc":
    "Nyers mintavételezett letöltési sebesség, ahogy az élő feldolgozási lánc metrikaexportálója jelenti.",
  "metrics.queueDepthsChart": "Sormélységek",
  "metrics.queueDepthsDesc":
    "A torlódás növekedése a letöltési, dekódolási, lemezre írási és helyreállítási szakaszokban.",
  "metrics.activeWorkersChart": "Aktív feldolgozók",
  "metrics.activeWorkersDesc":
    "Az élő feldolgozói terhelés az ellenőrzési, javítási és kicsomagolási szakaszokban.",
  "metrics.writeBufferChart": "Írási puffer",
  "metrics.writeBufferDesc":
    "Lemezre írásra váró pufferelt bájtok és pufferelt szegmensek száma.",
  "metrics.throughputRatesChart": "Átviteli sebességek",
  "metrics.throughputRatesDesc":
    "Az aktuális cikk/másodperc érték a dekódolási átviteli sebesség mellett a tempó gyors ellenőrzéséhez.",

  // API Keys
  "action.save": "Mentés",

  // Duplicate handling
  "upload.forceDesc":
    "A beküldés elfogadása a tartalmi és cikk-ujjlenyomat alapú duplikátumszabály ellenére. Az idempotencia-ütközések továbbra is érvényesek.",
  ...nextHu,
};

export default hu;
