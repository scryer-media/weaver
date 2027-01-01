// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextEs } from "../../../next/i18n/es.ts";

const es: LocaleDictionary = {
  "settings.networking": "Red",
  "settings.networkOverview": "Resumen",
  "settings.networkEgress": "Salida",
  "settings.networkRoutes": "Rutas",
  "settings.proxies": "Proxies",

  // Navigation
  "nav.settings": "Ajustes",
  "nav.sponsor": "Patrocinar",
  // In-application upgrade
  "applicationUpgrade.title": "Actualización de la aplicación",
  "applicationUpgrade.upToDate": "Weaver v{{version}} está actualizado.",
  "applicationUpgrade.available": "Weaver v{{version}} está disponible.",
  "applicationUpgrade.install": "Instalar v{{version}}",
  "applicationUpgrade.notEligible":
    "Weaver no puede actualizar esta instalación desde la aplicación ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "las actualizaciones en la aplicación están desactivadas",
  "applicationUpgrade.eligibility.managed_by_docker": "se ejecuta en Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew": "la gestiona Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "la gestiona un supervisor de Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "la gestiona WinGet",
  "applicationUpgrade.eligibility.eligible": "se puede actualizar",
  "applicationUpgrade.eligibility.unsupported_layout":
    "la estructura de su carpeta no es compatible",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "no se puede escribir en su carpeta",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS ejecuta la aplicación desde una copia temporal",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "la aplicación está en un volumen de solo lectura",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "la aplicación no se inició desde su icono de la barra de menús",
  "applicationUpgrade.failed":
    "La actualización a v{{version}} falló: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub no está disponible temporalmente. Intenta actualizar de nuevo más tarde.",
  "applicationUpgrade.completed": "Actualizado a v{{version}}.",
  "applicationUpgrade.phase.checking": "Comprobando la versión…",
  "applicationUpgrade.phase.downloading": "Descargando v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verificando la descarga…",
  "applicationUpgrade.phase.staging": "Descomprimiendo la actualización…",
  "applicationUpgrade.phase.applying": "Instalando v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Esperando permiso para instalar…",
  "applicationUpgrade.phase.restarting": "Reiniciando Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Reinicia este equipo para terminar la actualización.",
  "update.newVersionAria":
    "Abrir Weaver v{{version}} en GitHub en una pestaña nueva",

  // System information
  "systemInfo.diagnosticsFailed": "No se pudo crear el paquete de diagnóstico.",

  // Status labels
  "status.queued": "En cola",
  "status.downloading": "Descargando",
  "status.fetchingMetadata": "Obteniendo metadatos",
  "status.checkingFiles": "Comprobando archivos",
  "status.seeding": "Sembrando",
  "status.stalled": "Estancado",
  "status.propagating": "Propagándose",
  "status.fetchingRepairData": "Obteniendo datos de reparación",
  "status.verifying": "Verificando",
  "status.repairing": "Reparando",
  "status.extracting": "Extrayendo",
  "status.postProcessing": "Posprocesamiento",
  "status.awaitingQueueScripts": "Esperando los scripts de cola",
  "status.moving": "Moviendo",
  "status.sending": "Enviando al recurso compartido",
  "status.complete": "Completado",
  "status.failed": "Fallido",
  "status.paused": "Pausado",
  "status.finalizing": "Finalizando",
  "status.cancelled": "Cancelada",
  "phase.downloading": "Descargando",
  "phase.repairing": "Reparando",
  "phase.extracting": "Extrayendo",
  "phase.moving": "Moviendo",
  "phase.sending": "Enviando al recurso compartido",

  // Actions
  "action.pause": "Pausar",
  "action.resume": "Reanudar",
  "action.cancel": "Cancelar",
  "action.apply": "Aplicar",
  "action.delete": "Eliminar",
  "action.refresh": "Actualizar",
  "action.previous": "Anterior",
  "action.next": "Siguiente",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Estas descargas se detendrán y no se podrán reanudar.",
  "bulk.selected": "{{count}} seleccionadas",

  // Upload page
  "upload.noCategory": "Sin categoría",
  "upload.priorityLow": "Baja",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Alta",
  "upload.removeFile": "Quitar archivo",
  "upload.rejected": "La subida fue rechazada por el servidor.",
  "upload.stageExpired":
    "La subida preparada ha caducado. Vuelve a añadir el archivo.",

  // Jobs page
  "jobs.egressQuotaBadge": "Cuota de salida",
  "jobs.egressQuotaEta": "Hasta {{resetAt}}",
  "jobs.serverQuotaBadge": "Cuota del servidor",
  "jobs.serverQuotaEta": "Esperando cuota del servidor",
  "jobs.speedTestBadge": "Prueba",
  "jobs.wifiBadge": "Sin Wi-Fi",

  // Table headers
  "table.name": "Nombre",
  "table.status": "Estado",
  "table.priority": "Prioridad",
  "table.progress": "Progreso",
  "table.size": "Tamaño",

  // Timeline
  "timeline.finalizingDownload": "Finalizando descarga",
  "timeline.totalDuration": "Total",

  // Settings page
  "settings.unlimited": "Ilimitado",

  // History page
  "history.filterAll": "Todas",
  "table.category": "Categoría",
  "table.rowsPerPage": "Filas por página",

  // Servers page
  "servers.password": "Contraseña",

  // Categories
  "categories.title": "Categorías",

  // General settings
  "settings.saving": "Guardando…",

  // Metrics labels
  "metrics.downloaded": "Descargado",
  "metrics.decoded": "Decodificado",
  "metrics.committed": "Confirmado",
  "metrics.downloadSpeed": "Velocidad de descarga",
  "metrics.downloadQueue": "Cola de descarga",
  "metrics.decodePending": "Decodificación pendiente",
  "metrics.commitPending": "Confirmación pendiente",
  "metrics.writeBufferedBytes": "Bytes en búfer de escritura",
  "metrics.writeBufferedSegments": "Segmentos en búfer de escritura",
  "metrics.segmentsDownloaded": "Segmentos descargados",
  "metrics.segmentsDecoded": "Segmentos decodificados",
  "metrics.segmentsCommitted": "Segmentos confirmados",
  "metrics.articlesNotFound": "Artículos no encontrados",
  "metrics.decodeErrors": "Errores de decodificación",
  "metrics.crcErrors": "Errores CRC",
  "metrics.recoveryQueue": "Cola de recuperación",
  "metrics.articlesPerSec": "Artículos / seg",
  "metrics.decodeRate": "Tasa de decodificación",
  "metrics.verifyActive": "Verificación activa",
  "metrics.repairActive": "Reparación activa",
  "metrics.extractActive": "Extracción activa",
  "metrics.segmentsRetried": "Segmentos reintentados",
  "metrics.failedPermanent": "Fallos permanentes",
  "metrics.serverBodyDepth": "Profundidad de BODY",
  "metrics.serverBodyDepthSequential": "sec.",
  "metrics.serverLatencyBand.good": "buena",
  "metrics.serverLatencyBand.moderate": "moderada",
  "metrics.serverLatencyBand.slow": "lenta",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Rendimiento de descarga",
  "metrics.downloadThroughputDesc":
    "Flujo de bytes por segundo derivado de los contadores almacenados de descarga, decodificación y escritura.",
  "metrics.segmentsChart": "Segmentos",
  "metrics.segmentsDesc":
    "La rapidez con la que el proceso descarga, decodifica, escribe, reintenta y descarta segmentos.",
  "metrics.errorsChart": "Errores",
  "metrics.errorsDesc":
    "Tasas de fallo derivadas de contadores que revelan artículos ausentes, fallos de decodificación y problemas de CRC.",
  "metrics.downloadSpeedChart": "Velocidad de descarga",
  "metrics.downloadSpeedDesc":
    "Velocidad de descarga muestreada sin procesar, tal como la comunica el exportador de métricas en vivo.",
  "metrics.queueDepthsChart": "Profundidad de las colas",
  "metrics.queueDepthsDesc":
    "Crecimiento del trabajo pendiente en las etapas de descarga, decodificación, escritura y recuperación.",
  "metrics.activeWorkersChart": "Workers activos",
  "metrics.activeWorkersDesc":
    "Carga actual de los workers en las etapas de verificación, reparación y extracción.",
  "metrics.writeBufferChart": "Búfer de escritura",
  "metrics.writeBufferDesc":
    "Bytes y segmentos en búfer que esperan a escribirse en disco.",
  "metrics.throughputRatesChart": "Tasas de rendimiento",
  "metrics.throughputRatesDesc":
    "Artículos por segundo actuales junto al rendimiento de decodificación para comprobar el ritmo de un vistazo.",

  // API Keys
  "action.save": "Guardar",

  // Duplicate handling
  "upload.forceDesc":
    "Acepta este envío pese a la política de duplicados semántica y de artículos. Los conflictos de idempotencia se mantienen.",
  ...nextEs,
};

export default es;
