// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextIt } from "../../../next/i18n/it.ts";

const it: LocaleDictionary = {
  "settings.networking": "Rete",
  "settings.networkOverview": "Panoramica",
  "settings.networkEgress": "Uscita",
  "settings.networkRoutes": "Percorsi",
  "settings.proxies": "Proxy",

  // Navigation
  "nav.settings": "Impostazioni",
  "nav.sponsor": "Sostieni",
  // In-application upgrade
  "applicationUpgrade.title": "Aggiornamento dell'applicazione",
  "applicationUpgrade.upToDate": "Weaver v{{version}} è aggiornato.",
  "applicationUpgrade.available": "Weaver v{{version}} è disponibile.",
  "applicationUpgrade.install": "Installa la v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver non può aggiornare questa installazione dall’applicazione ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "gli aggiornamenti nell’app sono disattivati",
  "applicationUpgrade.eligibility.managed_by_docker":
    "è in esecuzione in Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew": "è gestita da Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "è gestita da un supervisore Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "è gestita da WinGet",
  "applicationUpgrade.eligibility.eligible": "può essere aggiornata",
  "applicationUpgrade.eligibility.unsupported_layout":
    "la struttura della sua cartella non è supportata",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "la sua cartella non è scrivibile",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS esegue l’app da una copia temporanea",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "l’app si trova su un volume di sola lettura",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "l’app non è stata avviata dalla sua icona nella barra dei menu",
  "applicationUpgrade.failed":
    "L'aggiornamento alla v{{version}} è fallito: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub è temporaneamente non disponibile. Riprova ad aggiornare più tardi.",
  "applicationUpgrade.completed": "Aggiornato alla v{{version}}.",
  "applicationUpgrade.phase.checking": "Controllo della release…",
  "applicationUpgrade.phase.downloading": "Download della v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verifica del download…",
  "applicationUpgrade.phase.staging": "Estrazione dell'aggiornamento…",
  "applicationUpgrade.phase.applying": "Installazione della v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "In attesa dell'autorizzazione a installare…",
  "applicationUpgrade.phase.restarting": "Riavvio di Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Riavvia questo computer per completare l'aggiornamento.",
  "update.newVersionAria":
    "Apri Weaver v{{version}} su GitHub in una nuova scheda",

  // System information
  "systemInfo.diagnosticsFailed":
    "Non è stato possibile creare il pacchetto diagnostico.",

  // Status labels
  "status.queued": "In coda",
  "status.downloading": "Download in corso",
  "status.fetchingMetadata": "Recupero dei metadati",
  "status.checkingFiles": "Controllo dei file",
  "status.seeding": "In seed",
  "status.stalled": "In stallo",
  "status.propagating": "In propagazione",
  "status.fetchingRepairData": "Recupero dei dati di riparazione",
  "status.verifying": "Verifica in corso",
  "status.repairing": "Riparazione in corso",
  "status.extracting": "Estrazione in corso",
  "status.postProcessing": "Post-elaborazione",
  "status.awaitingQueueScripts": "In attesa degli script di coda",
  "status.moving": "Spostamento in corso",
  "status.sending": "Invio alla condivisione in corso",
  "status.complete": "Completato",
  "status.failed": "Fallito",
  "status.paused": "In pausa",
  "status.finalizing": "Finalizzazione",
  "status.cancelled": "Annullato",
  "phase.downloading": "Download in corso",
  "phase.repairing": "Riparazione in corso",
  "phase.extracting": "Estrazione in corso",
  "phase.moving": "Spostamento in corso",
  "phase.sending": "Invio alla condivisione in corso",

  // Actions
  "action.pause": "Pausa",
  "action.resume": "Riprendi",
  "action.cancel": "Annulla",
  "action.apply": "Applica",
  "action.delete": "Elimina",
  "action.refresh": "Aggiorna",
  "action.previous": "Precedente",
  "action.next": "Successivo",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Questi download verranno interrotti e non potranno essere ripresi.",
  "bulk.selected": "{{count}} selezionati",

  // Upload page
  "upload.noCategory": "Nessuna categoria",
  "upload.priorityLow": "Bassa",
  "upload.priorityNormal": "Normale",
  "upload.priorityHigh": "Alta",
  "upload.removeFile": "Rimuovi File",
  "upload.rejected": "Il caricamento è stato rifiutato dal server.",
  "upload.stageExpired":
    "Il caricamento preparato è scaduto. Aggiungi di nuovo il file.",

  // Jobs page
  "jobs.egressQuotaBadge": "Quota di uscita",
  "jobs.egressQuotaEta": "Fino a {{resetAt}}",
  "jobs.serverQuotaBadge": "Quota server",
  "jobs.serverQuotaEta": "In attesa della quota server",
  "jobs.speedTestBadge": "Test",
  "jobs.wifiBadge": "Senza Wi-Fi",

  // Table headers
  "table.name": "Nome",
  "table.status": "Stato",
  "table.priority": "Priorità",
  "table.progress": "Avanzamento",
  "table.size": "Dimensione",

  // Timeline
  "timeline.finalizingDownload": "Finalizzazione del Download",
  "timeline.totalDuration": "Totale",

  // Settings page
  "settings.unlimited": "Illimitato",

  // History page
  "history.filterAll": "Tutti",
  "table.category": "Categoria",
  "table.rowsPerPage": "Righe per pagina",

  // Servers page
  "servers.password": "Password",

  // Categories
  "categories.title": "Categorie",

  // General settings
  "settings.saving": "Salvataggio…",

  // Metrics labels
  "metrics.downloaded": "Scaricato",
  "metrics.decoded": "Decodificato",
  "metrics.committed": "Confermato",
  "metrics.downloadSpeed": "Velocità di Download",
  "metrics.downloadQueue": "Coda Download",
  "metrics.decodePending": "Decodifica in Attesa",
  "metrics.commitPending": "Conferma in Attesa",
  "metrics.writeBufferedBytes": "Byte in Buffer di Scrittura",
  "metrics.writeBufferedSegments": "Segmenti in Buffer di Scrittura",
  "metrics.segmentsDownloaded": "Segmenti Scaricati",
  "metrics.segmentsDecoded": "Segmenti Decodificati",
  "metrics.segmentsCommitted": "Segmenti Confermati",
  "metrics.articlesNotFound": "Articoli Non Trovati",
  "metrics.decodeErrors": "Errori di Decodifica",
  "metrics.crcErrors": "Errori CRC",
  "metrics.recoveryQueue": "Coda di Recupero",
  "metrics.articlesPerSec": "Articoli / Sec",
  "metrics.decodeRate": "Velocità di Decodifica",
  "metrics.verifyActive": "Verifica Attiva",
  "metrics.repairActive": "Riparazione Attiva",
  "metrics.extractActive": "Estrazione Attiva",
  "metrics.segmentsRetried": "Segmenti Ritentati",
  "metrics.failedPermanent": "Fallimento Permanente",
  "metrics.serverBodyDepth": "Profondità BODY",
  "metrics.serverBodyDepthSequential": "seq.",
  "metrics.serverLatencyBand.good": "buona",
  "metrics.serverLatencyBand.moderate": "moderata",
  "metrics.serverLatencyBand.slow": "lenta",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 g",
  "metrics.range30d": "30 g",
  "metrics.downloadThroughputChart": "Velocità effettiva di download",
  "metrics.downloadThroughputDesc":
    "Flusso di byte al secondo ricavato dai contatori salvati di download, decodifica e scrittura.",
  "metrics.segmentsChart": "Segmenti",
  "metrics.segmentsDesc":
    "La velocità con cui la pipeline scarica, decodifica, scrive, ritenta e scarta i segmenti.",
  "metrics.errorsChart": "Errori",
  "metrics.errorsDesc":
    "Tassi di errore ricavati dai contatori, che rivelano articoli mancanti, errori di decodifica e problemi di CRC.",
  "metrics.downloadSpeedChart": "Velocità di download",
  "metrics.downloadSpeedDesc":
    "Velocità di download campionata e non elaborata, come riportata dall'esportatore in tempo reale delle metriche della pipeline.",
  "metrics.queueDepthsChart": "Profondità delle code",
  "metrics.queueDepthsDesc":
    "Crescita del lavoro arretrato nelle fasi di download, decodifica, scrittura e recupero.",
  "metrics.activeWorkersChart": "Worker attivi",
  "metrics.activeWorkersDesc":
    "Carico attuale dei worker nelle fasi di verifica, riparazione ed estrazione.",
  "metrics.writeBufferChart": "Buffer di scrittura",
  "metrics.writeBufferDesc":
    "Byte e segmenti nel buffer in attesa di essere scritti su disco.",
  "metrics.throughputRatesChart": "Tassi di elaborazione",
  "metrics.throughputRatesDesc":
    "Articoli al secondo attuali accanto alla velocità di decodifica, per un controllo rapido del ritmo.",

  // API Keys
  "action.save": "Salva",

  // Duplicate handling
  "upload.forceDesc":
    "Accetta questo invio nonostante la politica di duplicati semantica e degli articoli. I conflitti di idempotenza restano applicabili.",
  ...nextIt,
};

export default it;
