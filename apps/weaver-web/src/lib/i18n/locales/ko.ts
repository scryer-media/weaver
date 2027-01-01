// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextKo } from "../../../next/i18n/ko.ts";

const ko: LocaleDictionary = {
  "settings.networking": "네트워크",
  "settings.networkOverview": "개요",
  "settings.networkEgress": "송신",
  "settings.networkRoutes": "경로",
  "settings.proxies": "프록시",

  // Navigation
  "nav.settings": "설정",
  "nav.sponsor": "후원하기",
  // In-application upgrade
  "applicationUpgrade.title": "애플리케이션 업데이트",
  "applicationUpgrade.upToDate": "Weaver v{{version}}은 최신입니다.",
  "applicationUpgrade.available": "Weaver v{{version}}을 사용할 수 있습니다.",
  "applicationUpgrade.install": "v{{version}} 설치",
  "applicationUpgrade.notEligible":
    "Weaver 앱에서 이 설치를 업데이트할 수 없습니다 ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "앱 내 업데이트가 꺼져 있음",
  "applicationUpgrade.eligibility.managed_by_docker": "Docker에서 실행 중",
  "applicationUpgrade.eligibility.managed_by_homebrew": "Homebrew가 관리함",
  "applicationUpgrade.eligibility.windows_supervised":
    "Windows 감독 프로그램이 관리함",
  "applicationUpgrade.eligibility.managed_by_winget": "WinGet이 관리함",
  "applicationUpgrade.eligibility.eligible": "업데이트할 수 있음",
  "applicationUpgrade.eligibility.unsupported_layout":
    "폴더 구조가 지원되지 않음",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "폴더에 쓸 수 없음",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS가 임시 사본에서 앱을 실행 중",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "앱이 읽기 전용 볼륨에 있음",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "메뉴 막대 아이콘에서 시작되지 않음",
  "applicationUpgrade.failed":
    "v{{version}} 업데이트가 실패했습니다: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "현재 GitHub를 일시적으로 이용할 수 없습니다. 나중에 업데이트를 다시 시도해 주세요.",
  "applicationUpgrade.completed": "v{{version}}으로 업데이트했습니다.",
  "applicationUpgrade.phase.checking": "릴리스를 확인하고 있습니다…",
  "applicationUpgrade.phase.downloading":
    "v{{version}}을 다운로드하고 있습니다…",
  "applicationUpgrade.phase.verifying": "다운로드를 검증하고 있습니다…",
  "applicationUpgrade.phase.staging": "업데이트를 압축 해제하고 있습니다…",
  "applicationUpgrade.phase.applying": "v{{version}}을 설치하고 있습니다…",
  "applicationUpgrade.phase.awaiting_elevation":
    "설치 권한을 기다리고 있습니다…",
  "applicationUpgrade.phase.restarting": "Weaver를 다시 시작하고 있습니다…",
  "applicationUpgrade.phase.reboot_required":
    "업데이트를 마치려면 이 컴퓨터를 다시 시작하세요.",
  "update.newVersionAria": "GitHub에서 Weaver v{{version}}을 새 탭으로 열기",

  // System information
  "systemInfo.diagnosticsFailed": "진단 패키지를 만들 수 없습니다.",

  // Status labels
  "status.queued": "대기 중",
  "status.downloading": "다운로드 중",
  "status.fetchingMetadata": "메타데이터 가져오는 중",
  "status.checkingFiles": "파일 확인 중",
  "status.seeding": "시딩 중",
  "status.stalled": "정체됨",
  "status.propagating": "전파 중",
  "status.fetchingRepairData": "복구 데이터 가져오는 중",
  "status.verifying": "검증 중",
  "status.repairing": "복구 중",
  "status.extracting": "추출 중",
  "status.postProcessing": "후처리 중",
  "status.awaitingQueueScripts": "대기열 스크립트 대기 중",
  "status.moving": "이동 중",
  "status.sending": "공유로 보내는 중",
  "status.complete": "완료",
  "status.failed": "실패",
  "status.paused": "일시정지",
  "status.finalizing": "마무리 중",
  "status.cancelled": "취소됨",
  "phase.downloading": "다운로드 중",
  "phase.repairing": "복구 중",
  "phase.extracting": "추출 중",
  "phase.moving": "이동 중",
  "phase.sending": "공유로 보내는 중",

  // Actions
  "action.pause": "일시정지",
  "action.resume": "재개",
  "action.cancel": "취소",
  "action.apply": "적용",
  "action.delete": "삭제",
  "action.refresh": "새로고침",
  "action.previous": "이전",
  "action.next": "다음",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "이 다운로드들이 중단되며 재개할 수 없습니다.",
  "bulk.selected": "{{count}}개 선택됨",

  // Upload page
  "upload.noCategory": "카테고리 없음",
  "upload.priorityLow": "낮음",
  "upload.priorityNormal": "보통",
  "upload.priorityHigh": "높음",
  "upload.removeFile": "파일 제거",
  "upload.rejected": "업로드가 서버에서 거부되었습니다.",
  "upload.stageExpired":
    "준비된 업로드가 만료되었습니다. 파일을 다시 추가하세요.",

  // Jobs page
  "jobs.egressQuotaBadge": "송신 할당량",
  "jobs.egressQuotaEta": "{{resetAt}}까지",
  "jobs.serverQuotaBadge": "서버 할당량",
  "jobs.serverQuotaEta": "서버 할당량 대기 중",
  "jobs.speedTestBadge": "측정중",
  "jobs.wifiBadge": "Wi-Fi 없음",

  // Table headers
  "table.name": "이름",
  "table.status": "상태",
  "table.priority": "우선순위",
  "table.progress": "진행률",
  "table.size": "크기",

  // Timeline
  "timeline.finalizingDownload": "다운로드 마무리 중",
  "timeline.totalDuration": "총 시간",

  // Settings page
  "settings.unlimited": "무제한",

  // History page
  "history.filterAll": "전체",
  "table.category": "카테고리",
  "table.rowsPerPage": "페이지당 행 수",

  // Servers page
  "servers.password": "비밀번호",

  // Categories
  "categories.title": "카테고리",

  // General settings
  "settings.saving": "저장 중…",

  // Metrics labels
  "metrics.downloaded": "다운로드됨",
  "metrics.decoded": "디코딩됨",
  "metrics.committed": "커밋됨",
  "metrics.downloadSpeed": "다운로드 속도",
  "metrics.downloadQueue": "다운로드 대기열",
  "metrics.decodePending": "디코딩 대기",
  "metrics.commitPending": "커밋 대기",
  "metrics.writeBufferedBytes": "버퍼링된 쓰기 바이트",
  "metrics.writeBufferedSegments": "버퍼링된 쓰기 세그먼트",
  "metrics.segmentsDownloaded": "다운로드된 세그먼트",
  "metrics.segmentsDecoded": "디코딩된 세그먼트",
  "metrics.segmentsCommitted": "커밋된 세그먼트",
  "metrics.articlesNotFound": "아티클 미발견",
  "metrics.decodeErrors": "디코드 오류",
  "metrics.crcErrors": "CRC 오류",
  "metrics.recoveryQueue": "복구 대기열",
  "metrics.articlesPerSec": "아티클 / 초",
  "metrics.decodeRate": "디코드 속도",
  "metrics.verifyActive": "검증 활성",
  "metrics.repairActive": "복구 활성",
  "metrics.extractActive": "추출 활성",
  "metrics.segmentsRetried": "재시도된 세그먼트",
  "metrics.failedPermanent": "영구 실패",
  "metrics.serverBodyDepth": "BODY 깊이",
  "metrics.serverBodyDepthSequential": "순차",
  "metrics.serverLatencyBand.good": "양호",
  "metrics.serverLatencyBand.moderate": "보통",
  "metrics.serverLatencyBand.slow": "느림",
  "metrics.range10m": "10분",
  "metrics.range1h": "1시간",
  "metrics.range6h": "6시간",
  "metrics.range24h": "24시간",
  "metrics.range7d": "7일",
  "metrics.range30d": "30일",
  "metrics.downloadThroughputChart": "다운로드 처리량",
  "metrics.downloadThroughputDesc":
    "저장된 다운로드, 디코딩, 기록 카운터에서 계산한 초당 바이트 흐름입니다.",
  "metrics.segmentsChart": "세그먼트",
  "metrics.segmentsDesc":
    "파이프라인이 세그먼트를 다운로드, 디코딩, 기록, 재시도, 실패 처리하는 속도입니다.",
  "metrics.errorsChart": "오류",
  "metrics.errorsDesc":
    "카운터에서 계산한 실패율로, 누락된 기사, 디코딩 실패, CRC 문제를 보여 줍니다.",
  "metrics.downloadSpeedChart": "다운로드 속도",
  "metrics.downloadSpeedDesc":
    "파이프라인의 실시간 메트릭 내보내기가 보고하는, 가공하지 않은 다운로드 속도 샘플입니다.",
  "metrics.queueDepthsChart": "대기열 깊이",
  "metrics.queueDepthsDesc":
    "다운로드, 디코딩, 기록, 복구 단계에 쌓이는 작업량의 증가입니다.",
  "metrics.activeWorkersChart": "활성 워커",
  "metrics.activeWorkersDesc":
    "검증, 복구, 압축 해제 단계의 현재 워커 부하입니다.",
  "metrics.writeBufferChart": "쓰기 버퍼",
  "metrics.writeBufferDesc":
    "디스크에 기록되기를 기다리는 버퍼의 바이트 수와 세그먼트 수입니다.",
  "metrics.throughputRatesChart": "처리 속도",
  "metrics.throughputRatesDesc":
    "현재 초당 기사 수와 디코딩 처리량을 나란히 보여 주어 진행 속도를 빠르게 확인할 수 있습니다.",

  // API Keys
  "action.save": "저장",

  // Duplicate handling
  "upload.forceDesc":
    "의미 및 아티클 지문 중복 정책에도 이 제출을 수락합니다. 멱등성 충돌은 계속 적용됩니다.",
  ...nextKo,
};

export default ko;
