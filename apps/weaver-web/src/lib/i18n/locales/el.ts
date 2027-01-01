// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "../types";
import { nextEl } from "../../../next/i18n/el.ts";

const el: LocaleDictionary = {
  "settings.networking": "Δικτύωση",
  "settings.networkOverview": "Επισκόπηση",
  "settings.networkEgress": "Έξοδος",
  "settings.networkRoutes": "Διαδρομές",
  "settings.proxies": "Proxy",

  // Navigation
  "nav.settings": "Ρυθμίσεις",
  "nav.sponsor": "Χορηγία",
  // In-application upgrade
  "applicationUpgrade.title": "Ενημέρωση εφαρμογής",
  "applicationUpgrade.upToDate": "Το Weaver v{{version}} είναι ενημερωμένο.",
  "applicationUpgrade.available": "Το Weaver v{{version}} είναι διαθέσιμο.",
  "applicationUpgrade.install": "Εγκατάσταση v{{version}}",
  "applicationUpgrade.notEligible":
    "Το Weaver δεν μπορεί να ενημερώσει αυτή την εγκατάσταση μέσα από την εφαρμογή ({{reason}}).",
  "applicationUpgrade.eligibility.disabled_by_operator":
    "οι ενημερώσεις εντός εφαρμογής είναι απενεργοποιημένες",
  "applicationUpgrade.eligibility.managed_by_docker": "εκτελείται σε Docker",
  "applicationUpgrade.eligibility.managed_by_homebrew":
    "τη διαχειρίζεται το Homebrew",
  "applicationUpgrade.eligibility.windows_supervised":
    "τη διαχειρίζεται επόπτης των Windows",
  "applicationUpgrade.eligibility.managed_by_winget":
    "τη διαχειρίζεται το WinGet",
  "applicationUpgrade.eligibility.eligible": "μπορεί να ενημερωθεί",
  "applicationUpgrade.eligibility.unsupported_layout":
    "η δομή του φακέλου της δεν υποστηρίζεται",
  "applicationUpgrade.eligibility.install_dir_not_writable":
    "ο φάκελός της δεν είναι εγγράψιμος",
  "applicationUpgrade.eligibility.app_bundle_translocated":
    "το macOS εκτελεί την εφαρμογή από προσωρινό αντίγραφο",
  "applicationUpgrade.eligibility.app_bundle_read_only_volume":
    "η εφαρμογή βρίσκεται σε τόμο μόνο για ανάγνωση",
  "applicationUpgrade.eligibility.app_bundle_not_tray_supervised":
    "η εφαρμογή δεν ξεκίνησε από το εικονίδιό της στη γραμμή μενού",
  "applicationUpgrade.failed":
    "Η ενημέρωση στην v{{version}} απέτυχε: {{error}}",
  "applicationUpgrade.githubUnavailable":
    "Το GitHub δεν είναι προσωρινά διαθέσιμο. Δοκιμάστε ξανά την ενημέρωση αργότερα.",
  "applicationUpgrade.completed": "Ενημερώθηκε στην v{{version}}.",
  "applicationUpgrade.phase.checking": "Έλεγχος της έκδοσης…",
  "applicationUpgrade.phase.downloading": "Λήψη της v{{version}}…",
  "applicationUpgrade.phase.verifying": "Επαλήθευση της λήψης…",
  "applicationUpgrade.phase.staging": "Αποσυμπίεση της ενημέρωσης…",
  "applicationUpgrade.phase.applying": "Εγκατάσταση της v{{version}}…",
  "applicationUpgrade.phase.awaiting_elevation":
    "Αναμονή για άδεια εγκατάστασης…",
  "applicationUpgrade.phase.restarting": "Επανεκκίνηση του Weaver…",
  "applicationUpgrade.phase.reboot_required":
    "Επανεκκινήστε αυτόν τον υπολογιστή για να ολοκληρωθεί η ενημέρωση.",
  "update.newVersionAria":
    "Άνοιγμα του Weaver v{{version}} στο GitHub σε νέα καρτέλα",

  // System information
  "systemInfo.diagnosticsFailed":
    "Δεν ήταν δυνατή η δημιουργία του πακέτου διαγνωστικών.",

  // Status labels
  "status.queued": "Σε ουρά",
  "status.downloading": "Λήψη",
  "status.fetchingMetadata": "Λήψη μεταδεδομένων",
  "status.checkingFiles": "Έλεγχος αρχείων",
  "status.seeding": "Seeding",
  "status.stalled": "Σε στάση",
  "status.propagating": "Σε διάδοση",
  "status.fetchingRepairData": "Λήψη δεδομένων επιδιόρθωσης",
  "status.verifying": "Επαλήθευση",
  "status.repairing": "Επιδιόρθωση",
  "status.extracting": "Αποσυμπίεση",
  "status.postProcessing": "Μετεπεξεργασία",
  "status.awaitingQueueScripts": "Αναμονή για σενάρια ουράς",
  "status.moving": "Μετακίνηση",
  "status.sending": "Αποστολή σε κοινόχρηστο φάκελο",
  "status.complete": "Ολοκληρώθηκε",
  "status.failed": "Απέτυχε",
  "status.paused": "Σε παύση",
  "status.finalizing": "Οριστικοποίηση",
  "status.cancelled": "Ακυρώθηκε",
  "phase.downloading": "Λήψη",
  "phase.repairing": "Επιδιόρθωση",
  "phase.extracting": "Αποσυμπίεση",
  "phase.moving": "Μετακίνηση",
  "phase.sending": "Αποστολή σε κοινόχρηστο φάκελο",

  // Actions
  "action.pause": "Παύση",
  "action.resume": "Συνέχιση",
  "action.cancel": "Ακύρωση",
  "action.apply": "Εφαρμογή",
  "action.delete": "Διαγραφή",
  "action.refresh": "Ανανέωση",
  "action.previous": "Προηγούμενο",
  "action.next": "Επόμενο",

  // Confirmation dialogs
  "confirm.cancelSelectedMessage":
    "Αυτές οι λήψεις θα διακοπούν και δεν θα μπορούν να συνεχιστούν.",
  "bulk.selected": "{{count}} επιλεγμένα",

  // Upload page
  "upload.noCategory": "Χωρίς κατηγορία",
  "upload.priorityLow": "Χαμηλή",
  "upload.priorityNormal": "Κανονική",
  "upload.priorityHigh": "Υψηλή",
  "upload.removeFile": "Αφαίρεση αρχείου",
  "upload.rejected": "Ο διακομιστής απέρριψε τη μεταφόρτωση.",
  "upload.stageExpired":
    "Η προετοιμασμένη μεταφόρτωση έληξε. Προσθέστε ξανά το αρχείο.",

  // Jobs page
  "jobs.egressQuotaBadge": "Ποσόστωση εξόδου",
  "jobs.egressQuotaEta": "Έως {{resetAt}}",
  "jobs.serverQuotaBadge": "Ποσόστωση διακομιστή",
  "jobs.serverQuotaEta": "Αναμονή για την ποσόστωση του διακομιστή",
  "jobs.speedTestBadge": "Δοκιμή",
  "jobs.wifiBadge": "Χωρίς Wi-Fi",

  // Table headers
  "table.name": "Όνομα",
  "table.status": "Κατάσταση",
  "table.priority": "Προτεραιότητα",
  "table.progress": "Πρόοδος",
  "table.size": "Μέγεθος",

  // Timeline
  "timeline.finalizingDownload": "Οριστικοποίηση λήψης",
  "timeline.totalDuration": "Σύνολο",

  // Settings page
  "settings.unlimited": "Απεριόριστο",

  // History page
  "history.filterAll": "Όλα",
  "table.category": "Κατηγορία",
  "table.rowsPerPage": "Γραμμές ανά σελίδα",

  // Servers page
  "servers.password": "Κωδικός πρόσβασης",

  // Categories
  "categories.title": "Κατηγορίες",

  // General settings
  "settings.saving": "Αποθήκευση…",

  // Metrics labels
  "metrics.downloaded": "Ληφθέντα",
  "metrics.decoded": "Αποκωδικοποιημένα",
  "metrics.committed": "Εγγεγραμμένα",
  "metrics.downloadSpeed": "Ταχύτητα λήψης",
  "metrics.downloadQueue": "Ουρά λήψης",
  "metrics.decodePending": "Εκκρεμής αποκωδικοποίηση",
  "metrics.commitPending": "Εκκρεμής εγγραφή",
  "metrics.writeBufferedBytes": "Byte στην ενδιάμεση μνήμη εγγραφής",
  "metrics.writeBufferedSegments": "Τμήματα στην ενδιάμεση μνήμη εγγραφής",
  "metrics.segmentsDownloaded": "Ληφθέντα τμήματα",
  "metrics.segmentsDecoded": "Αποκωδικοποιημένα τμήματα",
  "metrics.segmentsCommitted": "Εγγεγραμμένα τμήματα",
  "metrics.articlesNotFound": "Άρθρα που δεν βρέθηκαν",
  "metrics.decodeErrors": "Σφάλματα αποκωδικοποίησης",
  "metrics.crcErrors": "Σφάλματα CRC",
  "metrics.recoveryQueue": "Ουρά ανάκτησης",
  "metrics.articlesPerSec": "Άρθρα / δευτ.",
  "metrics.decodeRate": "Ρυθμός αποκωδικοποίησης",
  "metrics.verifyActive": "Ενεργή επαλήθευση",
  "metrics.repairActive": "Ενεργή επιδιόρθωση",
  "metrics.extractActive": "Ενεργή αποσυμπίεση",
  "metrics.segmentsRetried": "Τμήματα με επανάληψη",
  "metrics.failedPermanent": "Οριστικές αποτυχίες",
  "metrics.serverBodyDepth": "Βάθος BODY",
  "metrics.serverBodyDepthSequential": "σειρ.",
  "metrics.serverLatencyBand.good": "καλή",
  "metrics.serverLatencyBand.moderate": "μέτρια",
  "metrics.serverLatencyBand.slow": "αργή",
  "metrics.range10m": "10m",
  "metrics.range1h": "1h",
  "metrics.range6h": "6h",
  "metrics.range24h": "24h",
  "metrics.range7d": "7d",
  "metrics.range30d": "30d",
  "metrics.downloadThroughputChart": "Ρυθμός μεταφοράς λήψης",
  "metrics.downloadThroughputDesc":
    "Ροή byte ανά δευτερόλεπτο, υπολογισμένη από τους αποθηκευμένους μετρητές λήψης, αποκωδικοποίησης και εγγραφής.",
  "metrics.segmentsChart": "Τμήματα",
  "metrics.segmentsDesc":
    "Πόσο γρήγορα η ροή επεξεργασίας λαμβάνει, αποκωδικοποιεί, εγγράφει, επαναλαμβάνει και αποτυγχάνει σε τμήματα.",
  "metrics.errorsChart": "Σφάλματα",
  "metrics.errorsDesc":
    "Ρυθμοί αποτυχίας από τους μετρητές, που αποκαλύπτουν κενά άρθρων, αποτυχίες αποκωδικοποίησης και προβλήματα CRC.",
  "metrics.downloadSpeedChart": "Ταχύτητα λήψης",
  "metrics.downloadSpeedDesc":
    "Ακατέργαστη δειγματοληπτική ταχύτητα λήψης, όπως την αναφέρει ο εξαγωγέας μετρήσεων της ροής επεξεργασίας σε πραγματικό χρόνο.",
  "metrics.queueDepthsChart": "Βάθος ουρών",
  "metrics.queueDepthsDesc":
    "Αύξηση των εκκρεμοτήτων στα στάδια λήψης, αποκωδικοποίησης, εγγραφής και ανάκτησης.",
  "metrics.activeWorkersChart": "Ενεργοί εργάτες",
  "metrics.activeWorkersDesc":
    "Τρέχουσα πίεση εργατών στα στάδια επαλήθευσης, επιδιόρθωσης και αποσυμπίεσης.",
  "metrics.writeBufferChart": "Ενδιάμεση μνήμη εγγραφής",
  "metrics.writeBufferDesc":
    "Byte και πλήθος τμημάτων στην ενδιάμεση μνήμη που περιμένουν να γραφτούν στον δίσκο.",
  "metrics.throughputRatesChart": "Ρυθμοί μεταφοράς",
  "metrics.throughputRatesDesc":
    "Τρέχοντα άρθρα ανά δευτερόλεπτο δίπλα στον ρυθμό αποκωδικοποίησης, για γρήγορο έλεγχο του ρυθμού.",

  // API Keys
  "action.save": "Αποθήκευση",

  // Duplicate handling
  "upload.forceDesc":
    "Αποδοχή αυτής της υποβολής παρά την πολιτική διπλοτύπων βάσει περιεχομένου και αποτυπώματος άρθρων. Οι διενέξεις αυτοδυναμίας εξακολουθούν να ισχύουν.",
  ...nextEl,
};

export default el;
