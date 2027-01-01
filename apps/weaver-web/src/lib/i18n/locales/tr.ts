// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextTr } from "../../../next/i18n/tr.ts";

const tr: LocaleDictionary = {
  "settings.networking": "Ağ",
  "settings.networkOverview": "Genel bakış",
  "settings.networkEgress": "Çıkış",
  "settings.networkRoutes": "Rotalar",
  "settings.proxies": "Proksiler",

  // Navigation
  "nav.settings": "Ayarlar",
  "nav.sponsor": "Destekle",
  // In-application upgrade
  "applicationUpgrade.title": "Uygulama güncellemesi",
  "applicationUpgrade.upToDate": "Weaver v{{version}} güncel.",
  "applicationUpgrade.available": "Weaver v{{version}} kullanılabilir.",
  "applicationUpgrade.install": "v{{version}} sürümünü yükle",
  "applicationUpgrade.notEligible":
    "Weaver bu kurulumu uygulama içinden güncelleyemiyor ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "uygulama içi güncellemeler kapalı",
  "applicationUpgrade.eligibility.managed_by_docker": "Docker’da çalışıyor",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "Homebrew tarafından yönetiliyor",
  "applicationUpgrade.eligibility.windows_supervised":
    "bir Windows denetleyicisi tarafından yönetiliyor",
  "applicationUpgrade.eligibility.managed_by_winget":
    "WinGet tarafından yönetiliyor",
  "applicationUpgrade.eligibility.eligible": "güncellenebilir",
  "applicationUpgrade.eligibility.unsupported_layout":
    "klasör düzeni desteklenmiyor",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "klasörüne yazılamıyor",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "macOS uygulamayı geçici bir kopyadan çalıştırıyor",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "uygulama salt okunur bir birimde",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "uygulama menü çubuğu simgesinden başlatılmadı",
  "applicationUpgrade.failed":
    "v{{version}} güncellemesi başarısız oldu: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "GitHub geçici olarak kullanılamıyor. Lütfen daha sonra yeniden güncellemeyi deneyin.",
  "applicationUpgrade.completed": "v{{version}} sürümüne güncellendi.",
  "applicationUpgrade.phase.checking": "Sürüm denetleniyor…",
  "applicationUpgrade.phase.downloading": "v{{version}} indiriliyor…",
  "applicationUpgrade.phase.verifying": "İndirme doğrulanıyor…",
  "applicationUpgrade.phase.staging": "Güncelleme açılıyor…",
  "applicationUpgrade.phase.applying": "v{{version}} kuruluyor…",
  "applicationUpgrade.phase.awaiting_elevation": "Kurulum izni bekleniyor…",
  "applicationUpgrade.phase.restarting": "Weaver yeniden başlatılıyor…",
  "applicationUpgrade.phase.reboot_required":
    "Güncellemeyi bitirmek için bu bilgisayarı yeniden başlatın.",
  "update.newVersionAria":
    "Weaver v{{version}} sürümünü GitHub'da yeni sekmede aç",

  // System information
  "systemInfo.diagnosticsFailed": "Tanılama paketi oluşturulamadı.",

  // Status labels
  "status.queued": "Kuyrukta",
  "status.downloading": "İndiriliyor",
  "status.fetchingMetadata": "Üst veri alınıyor",
  "status.checkingFiles": "Dosyalar denetleniyor",
  "status.seeding": "Gönderiliyor",
  "status.stalled": "Takıldı",
  "status.propagating": "Yayılıyor",
  "status.fetchingRepairData": "Onarım verisi alınıyor",
  "status.verifying": "Doğrulanıyor",
  "status.repairing": "Onarılıyor",
  "status.extracting": "Çıkarılıyor",
  "status.postProcessing": "Son işlem",
  "status.awaitingQueueScripts": "Kuyruk betikleri bekleniyor",
  "status.moving": "Taşınıyor",
  "status.sending": "Paylaşıma gönderiliyor",
  "status.complete": "Tamamlandı",
  "status.failed": "Başarısız",
  "status.paused": "Duraklatıldı",
  "status.finalizing": "Bitiriliyor",
  "status.cancelled": "İptal edildi",
  "phase.downloading": "İndiriliyor",
  "phase.repairing": "Onarılıyor",
  "phase.extracting": "Çıkarılıyor",
  "phase.moving": "Taşınıyor",
  "phase.sending": "Paylaşıma gönderiliyor",

  // Actions
  "action.pause": "Duraklat",
  "action.resume": "Sürdür",
  "action.cancel": "İptal",
  "action.apply": "Uygula",
  "action.delete": "Sil",
  "action.refresh": "Yenile",
  "action.previous": "Önceki",
  "action.next": "Sonraki",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Bu indirmeler durdurulacak ve sürdürülemeyecek.",
  "bulk.selected": "{{count}} seçili",

  // Upload page
  "upload.noCategory": "Kategori yok",
  "upload.priorityLow": "Düşük",
  "upload.priorityNormal": "Normal",
  "upload.priorityHigh": "Yüksek",
  "upload.removeFile": "Dosyayı kaldır",
  "upload.rejected": "Yükleme sunucu tarafından reddedildi.",
  "upload.stageExpired":
    "Hazırlanan yüklemenin süresi doldu. Dosyayı yeniden ekleyin.",

  // Jobs page
  "jobs.egressQuotaBadge": "Çıkış kotası",
  "jobs.egressQuotaEta": "{{resetAt}} zamanına kadar",
  "jobs.serverQuotaBadge": "Sunucu kotası",
  "jobs.serverQuotaEta": "Sunucu kotası bekleniyor",
  "jobs.speedTestBadge": "Test ediliyor",
  "jobs.wifiBadge": "Wi-Fi yok",

  // Table headers
  "table.name": "Ad",
  "table.status": "Durum",
  "table.priority": "Öncelik",
  "table.progress": "İlerleme",
  "table.size": "Boyut",

  // Timeline
  "timeline.finalizingDownload": "İndirme bitiriliyor",
  "timeline.totalDuration": "Toplam",

  // Settings page
  "settings.unlimited": "Sınırsız",

  // History page
  "history.filterAll": "Tümü",
  "table.category": "Kategori",
  "table.rowsPerPage": "Sayfa başına satır",

  // Servers page
  "servers.password": "Parola",

  // Categories
  "categories.title": "Kategoriler",

  // General settings
  "settings.saving": "Kaydediliyor…",

  // Metrics labels
  "metrics.downloaded": "İndirilen",
  "metrics.decoded": "Çözülen",
  "metrics.committed": "Diske yazılan",
  "metrics.downloadSpeed": "İndirme hızı",
  "metrics.downloadQueue": "İndirme kuyruğu",
  "metrics.decodePending": "Çözülmeyi bekleyen",
  "metrics.commitPending": "Yazılmayı bekleyen",
  "metrics.writeBufferedBytes": "Yazma arabelleğindeki bayt",
  "metrics.writeBufferedSegments": "Yazma arabelleğindeki segment",
  "metrics.segmentsDownloaded": "İndirilen segment",
  "metrics.segmentsDecoded": "Çözülen segment",
  "metrics.segmentsCommitted": "Diske yazılan segment",
  "metrics.articlesNotFound": "Bulunamayan makale",
  "metrics.decodeErrors": "Çözme hataları",
  "metrics.crcErrors": "CRC hataları",
  "metrics.recoveryQueue": "Kurtarma kuyruğu",
  "metrics.articlesPerSec": "Makale / sn",
  "metrics.decodeRate": "Çözme hızı",
  "metrics.verifyActive": "Etkin doğrulama",
  "metrics.repairActive": "Etkin onarım",
  "metrics.extractActive": "Etkin çıkarma",
  "metrics.segmentsRetried": "Yeniden denenen segment",
  "metrics.failedPermanent": "Kalıcı başarısız",
  "metrics.serverBodyDepth": "BODY derinliği",
  "metrics.serverBodyDepthSequential": "sıralı",
  "metrics.serverLatencyBand.good": "iyi",
  "metrics.serverLatencyBand.moderate": "orta",
  "metrics.serverLatencyBand.slow": "yavaş",
  "metrics.range10m": "10 dk",
  "metrics.range1h": "1 sa",
  "metrics.range6h": "6 sa",
  "metrics.range24h": "24 sa",
  "metrics.range7d": "7 g",
  "metrics.range30d": "30 g",
  "metrics.downloadThroughputChart": "İndirme verimi",
  "metrics.downloadThroughputDesc":
    "Kaydedilen indirme, çözme ve diske yazma sayaçlarından türetilen saniyelik bayt akışı.",
  "metrics.segmentsChart": "Segmentler",
  "metrics.segmentsDesc":
    "İşlem hattının segmentleri ne hızla indirdiği, çözdüğü, diske yazdığı, yeniden denediği ve başarısız saydığı.",
  "metrics.errorsChart": "Hatalar",
  "metrics.errorsDesc":
    "Makale boşluklarını, çözme hatalarını ve CRC sorunlarını gösteren, sayaçlardan türetilmiş hata oranları.",
  "metrics.downloadSpeedChart": "İndirme hızı",
  "metrics.downloadSpeedDesc":
    "Canlı işlem hattı ölçüm aktarıcısının bildirdiği ham örneklenmiş indirme hızı.",
  "metrics.queueDepthsChart": "Kuyruk derinlikleri",
  "metrics.queueDepthsDesc":
    "İndirme, çözme, diske yazma ve kurtarma aşamalarındaki birikmenin artışı.",
  "metrics.activeWorkersChart": "Etkin çalışanlar",
  "metrics.activeWorkersDesc":
    "Doğrulama, onarım ve çıkarma aşamalarındaki canlı çalışan yükü.",
  "metrics.writeBufferChart": "Yazma arabelleği",
  "metrics.writeBufferDesc":
    "Diske yazılmayı bekleyen arabelleğe alınmış bayt ve segment sayıları.",
  "metrics.throughputRatesChart": "Verim oranları",
  "metrics.throughputRatesDesc":
    "Hızlı tempo denetimi için saniyedeki güncel makale sayısı ve çözme verimi yan yana.",

  // API Keys
  "action.save": "Kaydet",

  // Duplicate handling
  "upload.forceDesc":
    "Anlamsal ve makale parmak izi yinelenen ilkesine rağmen bu yüklemeyi kabul et. Eşgüçlülük çakışmaları yine de geçerlidir.",
  ...nextTr,
};

export default tr;
