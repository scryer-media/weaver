// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextPt } from "../../../next/i18n/pt.ts";

const pt: LocaleDictionary = {
  "settings.networking": "Rede",
  "settings.networkOverview": "Visão geral",
  "settings.networkEgress": "Saída",
  "settings.networkRoutes": "Rotas",
  "settings.proxies": "Proxies",

  // Navigation
  "nav.settings": "Configurações",
  "nav.sponsor": "Patrocinar",
  // In-application upgrade
  "applicationUpgrade.title": "Atualização do aplicativo",
  "applicationUpgrade.upToDate": "O Weaver v{{version}} está atualizado.",
  "applicationUpgrade.available": "O Weaver v{{version}} está disponível.",
  "applicationUpgrade.install": "Instalar a v{{version}}",
  "applicationUpgrade.notEligible":
    "O Weaver não pode atualizar esta instalação pelo aplicativo ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "as atualizações na aplicação estão desativadas",
  "applicationUpgrade.eligibility.managed_by_docker": "é executada no Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "é gerida pelo Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "é gerida por um supervisor do Windows",
  "applicationUpgrade.eligibility.managed_by_winget": "é gerida pelo WinGet",
  "applicationUpgrade.eligibility.eligible": "pode ser atualizada",
  "applicationUpgrade.eligibility.unsupported_layout":
    "a estrutura da pasta não é suportada",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "não é possível escrever na pasta",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "o macOS executa a aplicação a partir de uma cópia temporária",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "a aplicação está num volume só de leitura",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "a aplicação não foi iniciada a partir do ícone na barra de menus",
  "applicationUpgrade.failed":
    "A atualização para a v{{version}} falhou: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "O GitHub está temporariamente indisponível. Tente atualizar novamente mais tarde.",
  "applicationUpgrade.completed": "Atualizado para a v{{version}}.",
  "applicationUpgrade.phase.checking": "Verificando a versão…",
  "applicationUpgrade.phase.downloading": "Baixando a v{{version}}…",
  "applicationUpgrade.phase.verifying": "Verificando o download…",
  "applicationUpgrade.phase.staging": "Descompactando a atualização…",
  "applicationUpgrade.phase.applying": "Instalando a v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Aguardando permissão para instalar…",
  "applicationUpgrade.phase.restarting": "Reiniciando o Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Reinicie este computador para concluir a atualização.",
  "update.newVersionAria":
    "Abrir o Weaver v{{version}} no GitHub em uma nova aba",

  // System information
  "systemInfo.diagnosticsFailed":
    "Não foi possível criar o pacote de diagnóstico.",

  // Status labels
  "status.queued": "Na fila",
  "status.downloading": "Baixando",
  "status.fetchingMetadata": "Obtendo metadados",
  "status.checkingFiles": "Verificando arquivos",
  "status.seeding": "Semeando",
  "status.stalled": "Parado",
  "status.propagating": "Propagando",
  "status.fetchingRepairData": "Obtendo dados de reparo",
  "status.verifying": "Verificando",
  "status.repairing": "Reparando",
  "status.extracting": "Extraindo",
  "status.postProcessing": "Pós-processamento",
  "status.awaitingQueueScripts": "Aguardando os scripts de fila",
  "status.moving": "Movendo",
  "status.sending": "Enviando para o compartilhamento",
  "status.complete": "Concluído",
  "status.failed": "Falhou",
  "status.paused": "Pausado",
  "status.finalizing": "Finalizando",
  "status.cancelled": "Cancelado",
  "phase.downloading": "Baixando",
  "phase.repairing": "Reparando",
  "phase.extracting": "Extraindo",
  "phase.moving": "Movendo",
  "phase.sending": "Enviando para o compartilhamento",

  // Actions
  "action.pause": "Pausar",
  "action.resume": "Retomar",
  "action.cancel": "Cancelar",
  "action.apply": "Aplicar",
  "action.delete": "Excluir",
  "action.refresh": "Atualizar",
  "action.previous": "Anterior",
  "action.next": "Próximo",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Esses downloads serão interrompidos e não poderão ser retomados.",
  "bulk.selected": "{{count}} selecionados",

  // Upload page
  "upload.noCategory": "Sem categoria",
  "upload.priorityLow": "Baixa",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Alta",
  "upload.removeFile": "Remover Arquivo",
  "upload.rejected": "O envio foi rejeitado pelo servidor.",
  "upload.stageExpired":
    "O envio preparado expirou. Adicione o arquivo novamente.",

  // Jobs page
  "jobs.egressQuotaBadge": "Cota de saída",
  "jobs.egressQuotaEta": "Até {{resetAt}}",
  "jobs.serverQuotaBadge": "Cota do servidor",
  "jobs.serverQuotaEta": "Aguardando cota do servidor",
  "jobs.speedTestBadge": "Teste",
  "jobs.wifiBadge": "Sem Wi-Fi",

  // Table headers
  "table.name": "Nome",
  "table.status": "Status",
  "table.priority": "Prioridade",
  "table.progress": "Progresso",
  "table.size": "Tamanho",

  // Timeline
  "timeline.finalizingDownload": "Finalizando Download",
  "timeline.totalDuration": "Total",

  // Settings page
  "settings.unlimited": "Ilimitado",

  // History page
  "history.filterAll": "Todos",
  "table.category": "Categoria",
  "table.rowsPerPage": "Linhas por página",

  // Servers page
  "servers.password": "Senha",

  // Categories
  "categories.title": "Categorias",

  // General settings
  "settings.saving": "Salvando…",

  // Metrics labels
  "metrics.downloaded": "Baixado",
  "metrics.decoded": "Decodificado",
  "metrics.committed": "Confirmado",
  "metrics.downloadSpeed": "Velocidade de Download",
  "metrics.downloadQueue": "Fila de Download",
  "metrics.decodePending": "Decodificação Pendente",
  "metrics.commitPending": "Confirmação Pendente",
  "metrics.writeBufferedBytes": "Bytes em Buffer de Escrita",
  "metrics.writeBufferedSegments": "Segmentos em Buffer de Escrita",
  "metrics.segmentsDownloaded": "Segmentos Baixados",
  "metrics.segmentsDecoded": "Segmentos Decodificados",
  "metrics.segmentsCommitted": "Segmentos Confirmados",
  "metrics.articlesNotFound": "Artigos Não Encontrados",
  "metrics.decodeErrors": "Erros de Decodificação",
  "metrics.crcErrors": "Erros de CRC",
  "metrics.recoveryQueue": "Fila de Recuperação",
  "metrics.articlesPerSec": "Artigos / Seg",
  "metrics.decodeRate": "Taxa de Decodificação",
  "metrics.verifyActive": "Verificação Ativa",
  "metrics.repairActive": "Reparo Ativo",
  "metrics.extractActive": "Extração Ativa",
  "metrics.segmentsRetried": "Segmentos Retentados",
  "metrics.failedPermanent": "Falha Permanente",
  "metrics.serverBodyDepth": "Profundidade de BODY",
  "metrics.serverBodyDepthSequential": "seq.",
  "metrics.serverLatencyBand.good": "boa",
  "metrics.serverLatencyBand.moderate": "moderada",
  "metrics.serverLatencyBand.slow": "lenta",
  "metrics.range10m": "10 min",
  "metrics.range1h": "1 h",
  "metrics.range6h": "6 h",
  "metrics.range24h": "24 h",
  "metrics.range7d": "7 d",
  "metrics.range30d": "30 d",
  "metrics.downloadThroughputChart": "Taxa de transferência de download",
  "metrics.downloadThroughputDesc":
    "Fluxo de bytes por segundo derivado dos contadores armazenados de download, decodificação e gravação.",
  "metrics.segmentsChart": "Segmentos",
  "metrics.segmentsDesc":
    "A rapidez com que o pipeline baixa, decodifica, grava, repete e descarta segmentos.",
  "metrics.errorsChart": "Erros",
  "metrics.errorsDesc":
    "Taxas de falha derivadas de contadores que revelam artigos ausentes, falhas de decodificação e problemas de CRC.",
  "metrics.downloadSpeedChart": "Velocidade de download",
  "metrics.downloadSpeedDesc":
    "Velocidade de download amostrada e sem tratamento, conforme informada pelo exportador de métricas ao vivo do pipeline.",
  "metrics.queueDepthsChart": "Profundidade das filas",
  "metrics.queueDepthsDesc":
    "Crescimento do trabalho pendente nas etapas de download, decodificação, gravação e recuperação.",
  "metrics.activeWorkersChart": "Workers ativos",
  "metrics.activeWorkersDesc":
    "Carga atual dos workers nas etapas de verificação, reparo e extração.",
  "metrics.writeBufferChart": "Buffer de gravação",
  "metrics.writeBufferDesc":
    "Bytes e segmentos em buffer aguardando a gravação em disco.",
  "metrics.throughputRatesChart": "Taxas de processamento",
  "metrics.throughputRatesDesc":
    "Artigos por segundo atuais ao lado da taxa de decodificação, para conferir o ritmo rapidamente.",

  // API Keys
  "action.save": "Salvar",

  // Duplicate handling
  "upload.forceDesc":
    "Aceita este envio apesar da política de duplicados semântica e de artigos. Conflitos de idempotência continuam aplicáveis.",
  ...nextPt,
};

export default pt;
