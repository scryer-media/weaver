// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextRo } from "../../../next/i18n/ro.ts";

const ro: LocaleDictionary = {
  "settings.networking": "Rețea",
  "settings.networkOverview": "Prezentare generală",
  "settings.networkEgress": "Ieșire",
  "settings.networkRoutes": "Rute",
  "settings.proxies": "Proxy-uri",

  // Navigation
  "nav.settings": "Setări",
  "nav.sponsor": "Sponsorizează",
  // In-application upgrade
  "applicationUpgrade.title": "Actualizarea aplicației",
  "applicationUpgrade.upToDate": "Weaver v{{version}} este actualizat.",
  "applicationUpgrade.available": "Weaver v{{version}} este disponibil.",
  "applicationUpgrade.install": "Instalează v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver nu poate actualiza această instalare din aplicație ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "actualizările din aplicație sunt dezactivate",
  "applicationUpgrade.eligibility.managed_by_docker": "rulează în Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "este gestionată de Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "este gestionată de un supervizor Windows",
  "applicationUpgrade.eligibility.managed_by_winget":
    "este gestionată de WinGet",
  "applicationUpgrade.eligibility.eligible": "poate fi actualizată",
  "applicationUpgrade.eligibility.unsupported_layout":
    "structura dosarului ei nu este acceptată",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "în dosarul ei nu se poate scrie",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS rulează aplicația dintr-o copie temporară",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "aplicația se află pe un volum doar în citire",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "aplicația nu a fost pornită din pictograma ei din bara de meniu",
  "applicationUpgrade.failed":
    "Actualizarea la v{{version}} a eșuat: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub este temporar indisponibil. Încercați din nou actualizarea mai târziu.",
  "applicationUpgrade.completed": "Actualizat la v{{version}}.",
  "applicationUpgrade.phase.checking": "Se verifică versiunea…",
  "applicationUpgrade.phase.downloading": "Se descarcă v{{version}}…",
  "applicationUpgrade.phase.verifying": "Se verifică descărcarea…",
  "applicationUpgrade.phase.staging": "Se dezarhivează actualizarea…",
  "applicationUpgrade.phase.applying": "Se instalează v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Se așteaptă permisiunea de instalare…",
  "applicationUpgrade.phase.restarting": "Se repornește Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Reporniți acest computer pentru a finaliza actualizarea.",
  "update.newVersionAria":
    "Deschide Weaver v{{version}} pe GitHub într-o filă nouă",

  // System information
  "systemInfo.diagnosticsFailed":
    "Pachetul de diagnosticare nu a putut fi creat.",

  // Status labels
  "status.queued": "În coadă",
  "status.downloading": "Se descarcă",
  "status.fetchingMetadata": "Se preiau metadatele",
  "status.checkingFiles": "Se verifică fișierele",
  "status.seeding": "Partajare",
  "status.stalled": "Stagnat",
  "status.propagating": "Propagare",
  "status.fetchingRepairData": "Se preiau datele de reparare",
  "status.verifying": "Se verifică",
  "status.repairing": "Se repară",
  "status.extracting": "Se dezarhivează",
  "status.postProcessing": "Post-procesare",
  "status.awaitingQueueScripts": "Se așteaptă scripturile de coadă",
  "status.moving": "Se mută",
  "status.sending": "Se trimite la partajare",
  "status.complete": "Finalizat",
  "status.failed": "Eșuat",
  "status.paused": "Întrerupt",
  "status.finalizing": "Finalizare",
  "status.cancelled": "Anulat",
  "phase.downloading": "Descărcare",
  "phase.repairing": "Reparare",
  "phase.extracting": "Dezarhivare",
  "phase.moving": "Mutare",
  "phase.sending": "Se trimite la partajare",

  // Actions
  "action.pause": "Întrerupe",
  "action.resume": "Reia",
  "action.cancel": "Anulează",
  "action.apply": "Aplică",
  "action.delete": "Șterge",
  "action.refresh": "Reîmprospătează",
  "action.previous": "Anterior",
  "action.next": "Următor",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Aceste descărcări vor fi oprite și nu vor mai putea fi reluate.",
  "bulk.selected": "Selectate: {{count}}",

  // Upload page
  "upload.noCategory": "Fără categorie",
  "upload.priorityLow": "Scăzută",
  "upload.priorityNormal": "Normală",
  "upload.priorityHigh": "Ridicată",
  "upload.removeFile": "Elimină fișierul",
  "upload.rejected": "Încărcarea a fost respinsă de server.",
  "upload.stageExpired":
    "Încărcarea pregătită a expirat. Adăugați din nou fișierul.",

  // Jobs page
  "jobs.egressQuotaBadge": "Cotă de ieșire",
  "jobs.egressQuotaEta": "Până la {{resetAt}}",
  "jobs.serverQuotaBadge": "Cota serverului",
  "jobs.serverQuotaEta": "Se așteaptă cota serverului",
  "jobs.speedTestBadge": "Testare",
  "jobs.wifiBadge": "Fără Wi-Fi",

  // Table headers
  "table.name": "Nume",
  "table.status": "Stare",
  "table.priority": "Prioritate",
  "table.progress": "Progres",
  "table.size": "Dimensiune",

  // Timeline
  "timeline.finalizingDownload": "Finalizarea descărcării",
  "timeline.totalDuration": "Total",

  // Settings page
  "settings.unlimited": "Nelimitat",

  // History page
  "history.filterAll": "Toate",
  "table.category": "Categorie",
  "table.rowsPerPage": "Rânduri pe pagină",

  // Servers page
  "servers.password": "Parolă",

  // Categories
  "categories.title": "Categorii",

  // General settings
  "settings.saving": "Se salvează…",

  // Metrics labels
  "metrics.downloaded": "Descărcat",
  "metrics.decoded": "Decodat",
  "metrics.committed": "Scris",
  "metrics.downloadSpeed": "Viteză de descărcare",
  "metrics.downloadQueue": "Coadă de descărcare",
  "metrics.decodePending": "Decodare în așteptare",
  "metrics.commitPending": "Scriere în așteptare",
  "metrics.writeBufferedBytes": "Octeți în bufferul de scriere",
  "metrics.writeBufferedSegments": "Segmente în bufferul de scriere",
  "metrics.segmentsDownloaded": "Segmente descărcate",
  "metrics.segmentsDecoded": "Segmente decodate",
  "metrics.segmentsCommitted": "Segmente scrise",
  "metrics.articlesNotFound": "Articole negăsite",
  "metrics.decodeErrors": "Erori de decodare",
  "metrics.crcErrors": "Erori CRC",
  "metrics.recoveryQueue": "Coadă de recuperare",
  "metrics.articlesPerSec": "Articole / s",
  "metrics.decodeRate": "Rată de decodare",
  "metrics.verifyActive": "Verificări active",
  "metrics.repairActive": "Reparări active",
  "metrics.extractActive": "Dezarhivări active",
  "metrics.segmentsRetried": "Segmente reîncercate",
  "metrics.failedPermanent": "Eșuate definitiv",
  "metrics.serverBodyDepth": "Adâncime BODY",
  "metrics.serverBodyDepthSequential": "secv.",
  "metrics.serverLatencyBand.good": "bună",
  "metrics.serverLatencyBand.moderate": "moderată",
  "metrics.serverLatencyBand.slow": "lentă",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 z",
  "metrics.range30d": "30 z",
  "metrics.downloadThroughputChart": "Debit de descărcare",
  "metrics.downloadThroughputDesc":
    "Fluxul de octeți pe secundă, derivat din contoarele stocate de descărcare, decodare și scriere.",
  "metrics.segmentsChart": "Segmente",
  "metrics.segmentsDesc":
    "Cât de repede descarcă, decodează, scrie, reîncearcă și eșuează segmente fluxul de procesare.",
  "metrics.errorsChart": "Erori",
  "metrics.errorsDesc":
    "Rate de eșec derivate din contoare, care arată goluri de articole, erori de decodare și probleme CRC.",
  "metrics.downloadSpeedChart": "Viteză de descărcare",
  "metrics.downloadSpeedDesc":
    "Viteza brută de descărcare eșantionată, așa cum o raportează exportatorul de metrici în timp real al fluxului de procesare.",
  "metrics.queueDepthsChart": "Adâncimea cozilor",
  "metrics.queueDepthsDesc":
    "Creșterea restanțelor în etapele de descărcare, decodare, scriere și recuperare.",
  "metrics.activeWorkersChart": "Procese de lucru active",
  "metrics.activeWorkersDesc":
    "Încărcarea în timp real a proceselor de lucru în etapele de verificare, reparare și dezarhivare.",
  "metrics.writeBufferChart": "Buffer de scriere",
  "metrics.writeBufferDesc":
    "Octeții și numărul de segmente din buffer care așteaptă să ajungă pe disc.",
  "metrics.throughputRatesChart": "Rate de debit",
  "metrics.throughputRatesDesc":
    "Articolele pe secundă curente alături de debitul de decodare, pentru verificări rapide de ritm.",

  // API Keys
  "action.save": "Salvează",

  // Duplicate handling
  "upload.forceDesc":
    "Acceptă această trimitere în ciuda politicii de duplicate (semantice și după amprenta articolelor). Conflictele de idempotență se aplică în continuare.",
  ...nextRo,
};

export default ro;
