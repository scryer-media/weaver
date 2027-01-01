// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextFr } from "../../../next/i18n/fr.ts";

const fr: LocaleDictionary = {
  "settings.networking": "Réseau",
  "settings.networkOverview": "Vue d'ensemble",
  "settings.networkEgress": "Sortie",
  "settings.networkRoutes": "Routes",
  "settings.proxies": "Proxys",

  // Navigation
  "nav.settings": "Paramètres",
  "nav.sponsor": "Sponsoriser",
  // In-application upgrade
  "applicationUpgrade.title": "Mise à jour de l'application",
  "applicationUpgrade.upToDate": "Weaver v{{version}} est à jour.",
  "applicationUpgrade.available": "Weaver v{{version}} est disponible.",
  "applicationUpgrade.install": "Installer la v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver ne peut pas mettre à jour cette installation depuis l’application ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "les mises à jour dans l’application sont désactivées",
  "applicationUpgrade.eligibility.managed_by_docker":
    "elle s’exécute dans Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "elle est gérée par Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "un superviseur Windows la gère",
  "applicationUpgrade.eligibility.managed_by_winget":
    "elle est gérée par WinGet",
  "applicationUpgrade.eligibility.eligible": "elle peut être mise à jour",
  "applicationUpgrade.eligibility.unsupported_layout":
    "la structure de son dossier n’est pas prise en charge",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "son dossier n’est pas accessible en écriture",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS exécute l’application depuis une copie temporaire",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "l’application se trouve sur un volume en lecture seule",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "l’application n’a pas été lancée depuis son icône de barre des menus",
  "applicationUpgrade.failed":
    "La mise à jour vers la v{{version}} a échoué : {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub est temporairement indisponible. Veuillez réessayer la mise à jour plus tard.",
  "applicationUpgrade.completed": "Mis à jour vers la v{{version}}.",
  "applicationUpgrade.phase.checking": "Vérification de la version…",
  "applicationUpgrade.phase.downloading": "Téléchargement de la v{{version}}…",
  "applicationUpgrade.phase.verifying": "Vérification du téléchargement…",
  "applicationUpgrade.phase.staging": "Décompression de la mise à jour…",
  "applicationUpgrade.phase.applying": "Installation de la v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Attente de l'autorisation d'installer…",
  "applicationUpgrade.phase.restarting": "Redémarrage de Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Redémarrez cet ordinateur pour terminer la mise à jour.",
  "update.newVersionAria":
    "Ouvrir Weaver v{{version}} sur GitHub dans un nouvel onglet",

  // System information
  "systemInfo.diagnosticsFailed":
    "Le paquet de diagnostic n'a pas pu être créé.",

  // Status labels
  "status.queued": "En attente",
  "status.downloading": "Téléchargement",
  "status.fetchingMetadata": "Récupération des métadonnées",
  "status.checkingFiles": "Vérification des fichiers",
  "status.seeding": "Partage",
  "status.stalled": "Bloqué",
  "status.propagating": "Propagation en cours",
  "status.fetchingRepairData": "Récupération des données de réparation",
  "status.verifying": "Vérification",
  "status.repairing": "Réparation",
  "status.extracting": "Extraction",
  "status.postProcessing": "Post-traitement",
  "status.awaitingQueueScripts": "En attente des scripts de file d'attente",
  "status.moving": "Déplacement",
  "status.sending": "Envoi vers le partage",
  "status.complete": "Terminé",
  "status.failed": "Échoué",
  "status.paused": "En pause",
  "status.finalizing": "Finalisation",
  "status.cancelled": "Annulé",
  "phase.downloading": "Téléchargement",
  "phase.repairing": "Réparation",
  "phase.extracting": "Extraction",
  "phase.moving": "Déplacement",
  "phase.sending": "Envoi vers le partage",

  // Actions
  "action.pause": "Pause",
  "action.resume": "Reprendre",
  "action.cancel": "Annuler",
  "action.apply": "Appliquer",
  "action.delete": "Supprimer",
  "action.refresh": "Actualiser",
  "action.previous": "Précédent",
  "action.next": "Suivant",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Ces téléchargements seront arrêtés et ne pourront pas être repris.",
  "bulk.selected": "{{count}} sélectionnés",

  // Upload page
  "upload.noCategory": "Aucune catégorie",
  "upload.priorityLow": "Basse",
  "upload.priorityNormal": "Normale",
  "upload.priorityHigh": "Haute",
  "upload.removeFile": "Retirer le fichier",
  "upload.rejected": "Le téléversement a été refusé par le serveur.",
  "upload.stageExpired":
    "Le téléversement en attente a expiré. Ajoutez de nouveau le fichier.",

  // Jobs page
  "jobs.egressQuotaBadge": "Quota de sortie",
  "jobs.egressQuotaEta": "Jusqu'au {{resetAt}}",
  "jobs.serverQuotaBadge": "Quota serveur",
  "jobs.serverQuotaEta": "En attente d'un quota serveur",
  "jobs.speedTestBadge": "Test",
  "jobs.wifiBadge": "Pas de Wi-Fi",

  // Table headers
  "table.name": "Nom",
  "table.status": "Statut",
  "table.priority": "Priorité",
  "table.progress": "Progression",
  "table.size": "Taille",

  // Timeline
  "timeline.finalizingDownload": "Finalisation du téléchargement",
  "timeline.totalDuration": "Total",

  // Settings page
  "settings.unlimited": "Illimité",

  // History page
  "history.filterAll": "Tout",
  "table.category": "Catégorie",
  "table.rowsPerPage": "Lignes par page",

  // Servers page
  "servers.password": "Mot de passe",

  // Categories
  "categories.title": "Catégories",

  // General settings
  "settings.saving": "Enregistrement…",

  // Metrics labels
  "metrics.downloaded": "Téléchargé",
  "metrics.decoded": "Décodé",
  "metrics.committed": "Validé",
  "metrics.downloadSpeed": "Vitesse de téléchargement",
  "metrics.downloadQueue": "File de téléchargement",
  "metrics.decodePending": "Décodage en attente",
  "metrics.commitPending": "Validation en attente",
  "metrics.writeBufferedBytes": "Octets en tampon d'écriture",
  "metrics.writeBufferedSegments": "Segments en tampon d'écriture",
  "metrics.segmentsDownloaded": "Segments téléchargés",
  "metrics.segmentsDecoded": "Segments décodés",
  "metrics.segmentsCommitted": "Segments validés",
  "metrics.articlesNotFound": "Articles introuvables",
  "metrics.decodeErrors": "Erreurs de décodage",
  "metrics.crcErrors": "Erreurs CRC",
  "metrics.recoveryQueue": "File de récupération",
  "metrics.articlesPerSec": "Articles / sec",
  "metrics.decodeRate": "Taux de décodage",
  "metrics.verifyActive": "Vérification active",
  "metrics.repairActive": "Réparation active",
  "metrics.extractActive": "Extraction active",
  "metrics.segmentsRetried": "Segments réessayés",
  "metrics.failedPermanent": "Échecs permanents",
  "metrics.serverBodyDepth": "Profondeur BODY",
  "metrics.serverBodyDepthSequential": "séq.",
  "metrics.serverLatencyBand.good": "bonne",
  "metrics.serverLatencyBand.moderate": "moyenne",
  "metrics.serverLatencyBand.slow": "lente",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 j",
  "metrics.range30d": "30 j",
  "metrics.downloadThroughputChart": "Débit de téléchargement",
  "metrics.downloadThroughputDesc":
    "Flux d'octets par seconde calculé à partir des compteurs enregistrés de téléchargement, de décodage et d'écriture.",
  "metrics.segmentsChart": "Segments",
  "metrics.segmentsDesc":
    "La vitesse à laquelle le pipeline télécharge, décode, écrit, retente et abandonne des segments.",
  "metrics.errorsChart": "Erreurs",
  "metrics.errorsDesc":
    "Taux d'échec calculés à partir des compteurs, qui révèlent les articles manquants, les échecs de décodage et les problèmes de CRC.",
  "metrics.downloadSpeedChart": "Vitesse de téléchargement",
  "metrics.downloadSpeedDesc":
    "Vitesse de téléchargement brute, échantillonnée telle que la rapporte l'export en direct des métriques du pipeline.",
  "metrics.queueDepthsChart": "Profondeur des files",
  "metrics.queueDepthsDesc":
    "Croissance du travail en attente aux étapes de téléchargement, de décodage, d'écriture et de récupération.",
  "metrics.activeWorkersChart": "Workers actifs",
  "metrics.activeWorkersDesc":
    "Charge actuelle des workers aux étapes de vérification, de réparation et d'extraction.",
  "metrics.writeBufferChart": "Tampon d'écriture",
  "metrics.writeBufferDesc":
    "Octets et segments en tampon en attente d'écriture sur le disque.",
  "metrics.throughputRatesChart": "Taux de débit",
  "metrics.throughputRatesDesc":
    "Articles par seconde actuels à côté du débit de décodage, pour vérifier le rythme d'un coup d'œil.",

  // API Keys
  "action.save": "Enregistrer",

  // Duplicate handling
  "upload.forceDesc":
    "Accepte cet envoi malgré la politique de doublons sémantique et d'articles. Les conflits d'idempotence restent applicables.",
  ...nextFr,
};

export default fr;
