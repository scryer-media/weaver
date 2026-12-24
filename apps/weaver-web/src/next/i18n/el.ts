// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocaleDictionary } from "@/lib/i18n/types";

export const nextEl: LocaleDictionary = {
  // Shell
  "next.nav.downloads": "Λήψεις",
  "next.nav.history": "Ιστορικό",
  "next.nav.systemInfo": "Πληροφορίες συστήματος",
  "next.nav.monitoring": "Παρακολούθηση",
  "next.nav.logs": "Αρχεία καταγραφής",
  "next.nav.crossSeeds": "Cross-seed",
  "next.nav.analyzer": "Αναλυτής",
  "next.nav.linkDevice": "Σύνδεση συσκευής",
  "next.settings.browserSetup": "Ρύθμιση σε πρόγραμμα περιήγησης",
  "next.job.details": "Λεπτομέρειες",
  "next.job.took": "Διάρκεια",
  "next.job.damaged": "Κατεστραμμένα",
  "next.job.location": "Τοποθεσία",
  "next.job.missingArticles": "Άρθρα που λείπουν",
  "next.job.damagedBlocks": "Κατεστραμμένα μπλοκ",
  "next.job.recoveryBlocks": "Μπλοκ ανάκτησης",
  "next.torrent.trackersAndPeers": "Tracker και peer",
  "next.devices.renew": "Νέος κωδικός",
  "next.devices.linked": "Συνδεδεμένες συσκευές",
  "next.protocol.nzbTag": "NZB",
  "next.protocol.torrentTag": "TOR",
  "next.nav.thisDevice": "Αυτή η συσκευή",
  "next.shell.closeNavigation": "Κλείσιμο πλοήγησης",
  "next.shell.openNavigation": "Άνοιγμα πλοήγησης",
  "next.shell.signOut": "Αποσύνδεση",
  "next.shell.signOutFailed": "Η αποσύνδεση απέτυχε",
  "next.shell.reconnectingPolling": "Επανασύνδεση — περιοδικός έλεγχος",
  "next.shell.reconnecting": "Επανασύνδεση",
  "next.shell.tooManyTabs": "Πάρα πολλές ανοιχτές καρτέλες",
  "next.shell.connected": "Συνδέθηκε",
  "next.shell.updateAvailable": "Διαθέσιμη ενημέρωση",
  "next.shell.updateVersion": "Κυκλοφόρησε η v{{version}}",
  "next.shell.throughput": "Ρυθμός μεταφοράς",
  "next.shell.peak": "μέγιστο {{value}} {{unit}}",
  "next.shell.noTraffic": "καμία κίνηση ακόμα",
  "next.shell.limit": "όριο {{value}} {{unit}}",
  "next.shell.scheduledLimit": "όριο χρονοπρογράμματος {{value}} {{unit}}",
  "next.shell.usenetDown": "Λήψη Usenet",
  "next.shell.torrentDown": "Λήψη torrent",
  "next.shell.torrentUp": "Αποστολή torrent",
  "next.title.paused": "Σε παύση - Weaver",
  "next.title.speed": "{{speed}} - Weaver",

  // Rail
  "next.rail.providers": "Πάροχοι",
  "next.rail.noneEnabled": "κανένας ενεργός",
  "next.rail.noneConfigured": "κανένας ρυθμισμένος",
  "next.rail.idle": "αδρανής",
  "next.rail.counts": "{{busy}} ενεργές · {{open}} ανοιχτές · {{max}} μέγ.",
  "next.rail.activity.downloading": "λήψη",
  "next.rail.activity.preparing": "προετοιμασία",
  "next.rail.activity.overLimit": "σε ανάπαυλα",
  "next.rail.activity.coolingDown": "σε ανάπαυλα",
  "next.rail.activity.degraded": "υποβαθμισμένος",
  "next.rail.activity.disabled": "απενεργοποιημένος",
  "next.rail.cause.overLimit": "Πάρα πολλές συνδέσεις",
  "next.rail.cause.overLimitRetry":
    "Πάρα πολλές συνδέσεις, νέα προσπάθεια σε {{time}}",
  "next.rail.cause.coolingDown": "σε παύση μετά από επαναλαμβανόμενα σφάλματα",
  "next.rail.cause.coolingDownResume":
    "σε παύση μετά από επαναλαμβανόμενα σφάλματα, συνέχιση σε {{time}}",
  "next.rail.cause.degraded": "σφάλματα σε πρόσφατα αιτήματα",
  "next.rail.cause.disabled":
    "σε παύση μετά από σφάλμα σύνδεσης ή επαναλαμβανόμενες αποτυχίες",
  "next.rail.cause.disabledRetry":
    "σε παύση μετά από σφάλμα σύνδεσης ή επαναλαμβανόμενες αποτυχίες, νέα προσπάθεια σε {{time}}",
  "next.rail.cause.preparing": "λήψη δεδομένων επιδιόρθωσης",
  "next.rail.addProvider": "Προσθήκη παρόχου",
  "next.rail.sinceRestart": "από την τελευταία επανεκκίνηση",
  "next.attention.title": "Προσοχή",
  "next.attention.overLimit":
    "Ο διακομιστής {{server}} ξεπέρασε το όριο συνδέσεων",
  "next.attention.backingOff": "σε αναμονή έως {{time}}",
  "next.attention.providerState": "{{host}}: {{state}}",
  "next.attention.consecutiveFailures.one": "{{count}} διαδοχική αποτυχία",
  "next.attention.consecutiveFailures.other": "{{count}} διαδοχικές αποτυχίες",
  "next.attention.quotaReached": "Εξαντλήθηκε η ποσόστωση του παρόχου",
  "next.attention.scheduleHold": "Οι λήψεις έχουν ανασταλεί από χρονοπρόγραμμα",
  "next.attention.waitingForWifi": "Αναμονή για Wi-Fi",
  "next.attention.resumes": "συνέχιση {{time}}",
  "next.provider.state.healthy": "υγιής",
  "next.provider.state.degraded": "υποβαθμισμένος",
  "next.provider.state.cooling_down": "σε ανάπαυλα",
  "next.provider.state.disabled": "απενεργοποιημένος",
  "next.categories.all": "Όλες οι κατηγορίες",
  "next.categories.uncategorised": "Χωρίς κατηγορία",
  "next.tags.title": "Ετικέτες",
  "next.tags.all": "Όλες οι ετικέτες",
  "next.tags.none": "Χωρίς ετικέτα",
  "next.tags.add": "Προσθήκη",
  "next.tags.remove": "Αφαίρεση {{tag}}",
  "next.tags.placeholder": "tv, hd",

  // Error page
  "next.errorPage.notFound": "Η σελίδα δεν βρέθηκε",
  "next.errorPage.requestFailed": "Το αίτημα απέτυχε ({{status}})",
  "next.errorPage.routingBody":
    "Το Weaver συνάντησε σφάλμα δρομολόγησης πριν ολοκληρωθεί η φόρτωση της σελίδας.",
  "next.errorPage.title": "Κάτι πήγε στραβά",
  "next.errorPage.renderBody":
    "Το Weaver συνάντησε απρόσμενο σφάλμα κατά την εμφάνιση αυτής της οθόνης.",
  "next.errorPage.goBack": "Επιστροφή",
  "next.errorPage.retry": "Επανάληψη",
  "next.errorPage.checking": "Έλεγχος…",
  "next.errorPage.unreachable":
    "Το Weaver δεν αποκρίνεται. Η σελίδα θα το ανοίξει μόλις απαντήσει.",
  "next.errorPage.details": "Τεχνικές λεπτομέρειες",

  // Shared components
  "next.common.clear": "Καθαρισμός",
  "next.common.remove": "Αφαίρεση",
  "next.common.confirm": "Επιβεβαίωση",
  "next.confirmOnce.dontShowAgain": "Να μην εμφανιστεί ξανά",
  "next.common.edit": "Επεξεργασία",
  "next.common.on": "Ενεργό",
  "next.common.off": "Ανενεργό",
  "next.pagination.rows": "Γραμμές",
  "next.pagination.range": "{{from}}–{{to}} από {{total}}",
  "next.pagination.empty": "0 από 0",
  "next.routing.proxyId": "Proxy #{{id}}",
  "next.routing.moveUp": "Μετακίνηση πάνω",
  "next.routing.moveDown": "Μετακίνηση κάτω",
  "next.routing.state.idle": "διαδρομή αδρανής",
  "next.routing.state.proxy": "διαδρομή μέσω proxy",
  "next.routing.state.direct": "διαδρομή απευθείας",
  "next.routing.state.blocked": "διαδρομή αποκλεισμένη",
  "next.storage.title": "Αποθηκευτικός χώρος",
  "next.storage.usage": "{{percent}}% πλήρες · {{free}} ελεύθερα",
  "next.storage.noCapacity": "δεν αναφέρθηκε χωρητικότητα",
  "next.storage.noneConfigured": "δεν έχει ρυθμιστεί αποθηκευτικός χώρος",
  "next.storage.caveat.dockerDesktop":
    "Κοινόχρηστος φάκελος Docker Desktop: μπορεί να είναι ο κύριος δίσκος του Mac",
  "next.storage.caveat.dockerDesktopDetail":
    "Η κοινή χρήση αρχείων VirtioFS του Docker Desktop αναφέρει τον κύριο δίσκο του Mac για κάθε κοινόχρηστο φάκελο, σε όποιον δίσκο κι αν βρίσκεται ο φάκελος. Αυτά τα στοιχεία μπορεί να μην αφορούν αυτόν τον φάκελο. Αν αλλάξετε την κοινή χρήση αρχείων του Docker Desktop σε gRPC FUSE ή εκτελέσετε το Weaver εκτός Docker Desktop, θα αναφέρεται ο πραγματικός δίσκος.",
  "next.waterfall.extractedFiles": "Αρχεία που αποσυμπιέστηκαν ({{count}})",
  "next.chart.loading": "Φόρτωση: {{title}}",
  "next.common.timeLeft": "Υπολειπόμενος χρόνος",
  "next.common.loading": "Φόρτωση",
  "next.common.files": "Αρχεία",
  "next.common.optional": "προαιρετικό",
  "next.common.selectItem": "Επιλογή: {{name}}",
  "next.common.moreActions": "Περισσότερες ενέργειες",
  "next.group.active": "Σε εξέλιξη",
  "next.group.attention": "Απαιτούν προσοχή",
  "next.group.note.paused": "συνεχίστε για να προχωρήσουν",
  "next.group.note.attention": "ακυρώθηκαν ή απέτυχαν",
  "next.status.percentOf.DOWNLOADING": "{{percent}} της λήψης",
  "next.status.percentOf.REPAIRING": "{{percent}} της επιδιόρθωσης",
  "next.status.percentOf.EXTRACTING": "{{percent}} της αποσυμπίεσης",
  "next.status.percentOf.MOVING": "{{percent}} της μετακίνησης",
  "next.status.percentOf.SENDING":
    "{{percent}} της αποστολής στον κοινόχρηστο φάκελο",
  "next.status.wait.propagation_delay": "καθυστέρηση διάδοσης",
  "next.downloads.search": "Αναζήτηση λήψεων",
  "next.downloads.resumeAll": "Συνέχιση Weaver",
  "next.downloads.pauseAll": "Παύση Weaver",
  "next.downloads.pauseTorrents": "Παύση torrent",
  "next.downloads.scheduleSeeding": "{{rule}}: {{count}} σε seeding",
  "next.downloads.resumeTorrents": "Συνέχιση torrent",
  "next.downloads.pauseForMenu": "Επιλογές παύσης",
  "next.downloads.pauseFor30m": "Παύση για 30 λεπτά",
  "next.downloads.pauseFor1h": "Παύση για 1 ώρα",
  "next.downloads.pauseFor2h": "Παύση για 2 ώρες",
  "next.downloads.pauseFor8h": "Παύση για 8 ώρες",
  "next.downloads.resumingIn": "Συνέχιση σε {{time}}",
  "next.downloads.torrentsResumingIn": "Τα torrent συνεχίζουν σε {{time}}",
  "next.downloads.resumeNow": "Συνέχιση τώρα",
  "next.downloads.completeIn": "Ολοκλήρωση σε",
  "next.downloads.leftToFetch": "απομένουν {{size}} για λήψη",
  "next.downloads.fetchingQueue": "λήψη της ουράς",
  "next.downloads.queueClear": "η ουρά είναι άδεια",
  "next.downloads.sortBy": "Ταξινόμηση κατά",
  "next.downloads.sortMenu": "Ταξινόμηση λήψεων",
  "next.downloads.showingPage": "εμφανίζονται {{shown}} από {{total}} λήψεις",
  "next.downloads.selectAllMatching": "Επιλογή όλων ({{count}})",
  "next.downloads.selectionChanged": "Η επιλογή άλλαξε",
  "next.downloads.shown": "Εμφανίζονται {{shown}} από {{total}} λήψεις",
  "next.downloads.loadingBody": "Λήψη της ουράς.",
  "next.downloads.emptyTitle": "Καμία ενεργή λήψη",
  "next.downloads.emptyBody":
    "Προσθέστε ένα NZB ή torrent ή αφήστε ένα οπουδήποτε σε αυτή τη λίστα.",
  "next.downloads.emptyBodyNzb":
    "Προσθέστε ένα NZB ή αφήστε ένα οπουδήποτε σε αυτή τη λίστα.",
  "next.downloads.noMatchTitle": "Τίποτα δεν ταιριάζει σε αυτή την προβολή",
  "next.downloads.noMatchBody":
    "Καθαρίστε την αναζήτηση ή επιλέξτε άλλο φίλτρο.",
  "next.downloads.selectGroup": "Επιλογή όλων των λήψεων της ομάδας {{group}}",
  "next.downloads.dropHint":
    "Αφήστε εδώ για προσθήκη αυτών των αρχείων NZB ή torrent",
  "next.downloads.dropHintNzb": "Αφήστε εδώ για προσθήκη αυτών των αρχείων NZB",
  "next.downloads.waitPaused": "σε παύση",
  "next.downloads.setPriority": "Ορισμός προτεραιότητας",
  "next.downloads.setCategory": "Ορισμός κατηγορίας",
  "next.downloads.cancelTitle": "Ακύρωση λήψεων",
  "next.downloads.cancelDeleteTorrentFiles":
    "Διαγραφή και των αρχείων των torrent",
  "next.downloads.keepDownloading": "Συνέχιση λήψης",
  "next.downloads.bulk.paused.one": "Τέθηκε σε παύση 1 λήψη",
  "next.downloads.bulk.paused.other": "Τέθηκαν σε παύση {{count}} λήψεις",
  "next.downloads.bulk.pausedPartial":
    "Τέθηκαν σε παύση {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.downloads.bulk.resumed.one": "Συνεχίστηκε 1 λήψη",
  "next.downloads.bulk.resumed.other": "Συνεχίστηκαν {{count}} λήψεις",
  "next.downloads.bulk.resumedPartial":
    "Συνεχίστηκαν {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.downloads.bulk.priority.one": "Ορίστηκε προτεραιότητα σε 1 λήψη",
  "next.downloads.bulk.priority.other":
    "Ορίστηκε προτεραιότητα σε {{count}} λήψεις",
  "next.downloads.bulk.priorityPartial":
    "Ορίστηκε προτεραιότητα σε {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.downloads.bulk.category.one": "Ορίστηκε κατηγορία σε 1 λήψη",
  "next.downloads.bulk.category.other":
    "Ορίστηκε κατηγορία σε {{count}} λήψεις",
  "next.downloads.bulk.categoryPartial":
    "Ορίστηκε κατηγορία σε {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.downloads.bulk.cancelled.one": "Ακυρώθηκε 1 λήψη",
  "next.downloads.bulk.cancelled.other": "Ακυρώθηκαν {{count}} λήψεις",
  "next.downloads.bulk.cancelledPartial":
    "Ακυρώθηκαν {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.downloads.bulk.failed":
    "Οι επιλεγμένες λήψεις δεν άλλαξαν — {{message}}",
  "next.inspector.selected": "Επιλεγμένη λήψη",
  "next.inspector.openDetail": "Άνοιγμα λεπτομερειών εργασίας",
  "next.inspector.filesShown": "{{shown}} από {{count}}",
  "next.inspector.totalSize": "Συνολικό μέγεθος",
  "next.inspector.rate": "Ρυθμός",
  "next.inspector.seedingTime": "Χρόνος seeding",
  "next.inspector.destination": "Προορισμός",
  "next.inspector.noFiles":
    "Δεν έχει γραφτεί τίποτα ακόμα — τα αρχεία εμφανίζονται μόλις η λήψη φτάσει στον προορισμό της.",
  "next.inspector.topOfQueue": "Κορυφή ουράς",
  "next.inspector.stopScripts": "Διακοπή σεναρίων",
  "next.inspector.removeDownload": "Αφαίρεση λήψης",
  "next.speedLimit.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση του ορίου ταχύτητας.",
  "next.speedLimit.bySchedule": "Όριο ταχύτητας από χρονοπρόγραμμα",
  "next.speedLimit.buttonTitle": "Όριο ταχύτητας λήψης",
  "next.speedLimit.title": "Όρια",
  "next.speedLimit.adjustCaps": "Προσαρμογή ορίων εύρους ζώνης",
  "next.speedLimit.perEgress": "Ρυθμίσεις ανά έξοδο",
  "next.speedLimit.global": "Καθολικά όρια",
  "next.speedLimit.ceiling": "Ταχύτητα λήψης",
  "next.speedLimit.ceilingAria": "Όριο ταχύτητας σε megabyte ανά δευτερόλεπτο",
  "next.speedLimit.upload": "Ταχύτητα αποστολής",
  "next.speedLimit.uploadAria": "Όριο αποστολής σε megabyte ανά δευτερόλεπτο",
  "next.speedLimit.scheduleHolding":
    "Ένα χρονοπρόγραμμα περιορίζει αυτή τη στιγμή τις λήψεις στα {{rate}}.",
  "next.addNzb.title": "Προσθήκη",
  "next.addNzb.submitOne": "Προσθήκη λήψης",
  "next.addNzb.submitMany": "Προσθήκη {{count}} λήψεων",
  "next.addNzb.dropZone":
    "Αφήστε εδώ αρχεία NZB ή torrent ή κάντε κλικ για επιλογή",
  "next.addNzb.dropZoneNzb": "Αφήστε εδώ αρχεία NZB ή κάντε κλικ για επιλογή",
  "next.addNzb.unsupportedFile": "Μη υποστηριζόμενη επέκταση αρχείου.",
  "next.addNzb.status.queued": "σε ουρά",
  "next.addNzb.status.staging": "προετοιμασία",
  "next.addNzb.status.staged": "έτοιμο",
  "next.addNzb.status.failed": "απέτυχε",
  "next.addNzb.status.submitting": "υποβολή",
  "next.addNzb.status.submitted": "υποβλήθηκε",
  "next.addNzb.status.blocked": "αποκλείστηκε",
  "next.addNzb.forceTitle": "Προσθήκη των διπλοτύπων παρ' όλα αυτά;",
  "next.addNzb.forceNote": "{{count}} αποκλείστηκαν",
  "next.addNzb.forceBody.one":
    "Αυτό το NZB απορρίφθηκε από την πολιτική διπλοτύπων:",
  "next.addNzb.forceBody.other":
    "Αυτά τα {{count}} NZB απορρίφθηκαν από την πολιτική διπλοτύπων:",
  "next.addNzb.andMore": "και {{count}} ακόμα",
  "next.addNzb.forceConfirm.one": "Προσθήκη παρ' όλα αυτά",
  "next.addNzb.forceConfirm.other": "Προσθήκη {{count}} παρ' όλα αυτά",
  "next.addNzb.forceDismiss.one": "Να παραλειφθεί",
  "next.addNzb.forceDismiss.other": "Να παραλειφθούν",
  "next.folders.choose": "Επιλογή φακέλου",
  "next.folders.readFailed": "Δεν ήταν δυνατή η ανάγνωση του φακέλου.",
  "next.folders.createFailed": "Ο φάκελος δεν δημιουργήθηκε.",
  "next.folders.use": "Χρήση αυτού του φακέλου",
  "next.folders.path": "Διαδρομή φακέλου",
  "next.folders.go": "Μετάβαση",
  "next.folders.filter": "Φιλτράρισμα φακέλων",
  "next.folders.filterPlaceholder": "φίλτρο",
  "next.folders.folder": "Φάκελος",
  "next.folders.count.one": "{{count}} φάκελος",
  "next.folders.count.other": "{{count}} φάκελοι",
  "next.folders.filtered.one": "{{shown}} από {{count}} φάκελο",
  "next.folders.filtered.other": "{{shown}} από {{count}} φακέλους",
  "next.folders.topLevel": "ανώτατο επίπεδο",
  "next.folders.upOne": "ένα επίπεδο πάνω",
  "next.folders.reading": "Ανάγνωση φακέλου…",
  "next.folders.empty": "Δεν υπάρχουν φάκελοι εδώ.",
  "next.folders.noMatch": "Κανένας φάκελος δεν ταιριάζει στο φίλτρο.",
  "next.folders.newName": "Όνομα νέου φακέλου",
  "next.folders.newNamePlaceholder": "όνομα νέου φακέλου",
  "next.folders.create": "Δημιουργία φακέλου",
  "next.folders.browse": "Περιήγηση",
  "next.files.choose": "Επιλογή αρχείου",
  "next.files.use": "Χρήση αυτού του αρχείου",
  "next.files.filter": "Φιλτράρισμα αρχείων και φακέλων",
  "next.files.name": "Όνομα",
  "next.files.empty": "Δεν υπάρχει τίποτα εδώ.",
  "next.files.noMatch": "Τίποτα δεν ταιριάζει στο φίλτρο.",
  "next.rail.uptime": "Χρόνος λειτουργίας",
  "next.downloads.tabDownloading": "Λήψη",
  "next.downloads.tabSeeding": "Seeding",
  "next.status.propagationUntil":
    "Αναμονή για διάδοση. Η λήψη ξεκινά στις {{time}}.",
  "next.day.today": "Σήμερα",
  "next.day.yesterday": "Χθες",
  "next.day.undated": "Χωρίς ημερομηνία",
  "next.deletes.title": "Διαγραφή στοιχείων ιστορικού",
  "next.deletes.tracked": "{{count}} σε παρακολούθηση",
  "next.deletes.running": "{{count}} σε εξέλιξη",
  "next.deletes.queued": "{{count}} σε ουρά",
  "next.deletes.failed": "{{count}} απέτυχαν",
  "next.deletes.notAccepted": "Η διαγραφή δεν έγινε δεκτή.",
  "next.timeline.now": "τώρα",
  "next.timeline.pending": "σε εκκρεμότητα",
  "next.timeline.propagating": "Αναμονή για διάδοση",
  "next.timeline.set": "σύνολο {{name}}",
  "next.timeline.stage.PENDING_DOWNLOAD": "Αναμονή για έναρξη",
  "next.timeline.stage.DOWNLOADING": "Λήψη",
  "next.timeline.stage.PAUSED": "Σε παύση",
  "next.timeline.stage.FINALIZING_DOWNLOAD": "Οριστικοποίηση",
  "next.timeline.stage.VERIFYING": "Επαλήθευση",
  "next.timeline.stage.REPAIRING": "Επιδιόρθωση",
  "next.timeline.stage.EXTRACTING": "Αποσυμπίεση",
  "next.timeline.stage.FINAL_MOVE": "Τελική μετακίνηση",
  "next.timeline.stage.INTERRUPTED": "Διακόπηκε",
  "next.timeline.span.EXTRACTING": "Αποσυμπίεση",
  "next.timeline.span.WAITING_FOR_VOLUME": "Αναμονή για τόμο",
  "next.timeline.span.APPENDING": "Προσάρτηση",
  "next.timeline.member.RUNNING": "σε εξέλιξη",
  "next.timeline.member.INTERRUPTED": "διακόπηκε",
  "next.timeline.member.COMPLETE": "ολοκληρώθηκε",
  "next.timeline.member.AWAITING_REPAIR": "αναμονή επιδιόρθωσης",
  "next.timeline.member.FAILED": "απέτυχε",
  "next.timeline.windowRunning": "ξεκίνησε {{time}} · εκτελείται ακόμα",
  "next.timeline.soFar": "{{span}} μέχρι στιγμής",
  "next.timeline.noteRunning":
    "στάδιο {{stage}} από {{stages}} · πέρασαν {{span}}",
  "next.timeline.noteDone.one": "{{count}} στάδιο · {{span}} συνολικά",
  "next.timeline.noteDone.other": "{{count}} στάδια · {{span}} συνολικά",
  "next.completed.sort.newest": "Νεότερα πρώτα",
  "next.completed.sort.largest": "Μεγαλύτερα πρώτα",
  "next.completed.sort.integrity": "Χαμηλότερη ακεραιότητα πρώτα",
  "next.completed.sortMenu": "Ταξινόμηση ολοκληρωμένων",
  "next.completed.bulk.requeued.one": "{{count}} εγγραφή μπήκε ξανά στην ουρά",
  "next.completed.bulk.requeued.other":
    "{{count}} εγγραφές μπήκαν ξανά στην ουρά",
  "next.completed.bulk.requeuedPartial":
    "Μπήκαν ξανά στην ουρά {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.completed.bulk.rerun.one":
    "Τα σενάρια εκτελέστηκαν ξανά για {{count}} εγγραφή",
  "next.completed.bulk.rerun.other":
    "Τα σενάρια εκτελέστηκαν ξανά για {{count}} εγγραφές",
  "next.completed.bulk.rerunPartial":
    "Τα σενάρια εκτελέστηκαν ξανά για {{done}} από {{total}} — {{refused}} απορρίφθηκαν",
  "next.completed.redownload": "Νέα λήψη",
  "next.completed.rerunScripts": "Επανεκτέλεση σεναρίων",
  "next.completed.exported.one": "Εξήχθη αυτή η σελίδα — {{count}} εγγραφή",
  "next.completed.exported.other": "Εξήχθη αυτή η σελίδα — {{count}} εγγραφές",
  "next.completed.kept.one": "Διατηρήθηκε {{count}} εργασία",
  "next.completed.kept.other": "Διατηρήθηκαν {{count}} εργασίες",
  "next.completed.filterLabel": "Φιλτράρισμα ολοκληρωμένων κατά όνομα",
  "next.completed.filterPlaceholder": "Φιλτράρισμα κατά όνομα",
  "next.completed.export": "Εξαγωγή λίστας",
  "next.completed.storage": "Αποθηκευτικός χώρος",
  "next.completed.jobsUnit.one": "εργασία",
  "next.completed.jobsUnit.other": "εργασίες",
  "next.completed.downloaded": "{{size}} ληφθέντα",
  "next.completed.complete": "Ολοκληρωμένες",
  "next.completed.ofTotal": "από {{total}}",
  "next.completed.avgThroughput": "Μέσος ρυθμός μεταφοράς",
  "next.completed.nothingFinished": "τίποτα δεν ολοκληρώθηκε ακόμα",
  "next.completed.rateToday": "από άκρο σε άκρο, σήμερα",
  "next.completed.rateRecent.one": "από άκρο σε άκρο, τελευταία εργασία",
  "next.completed.rateRecent.other":
    "από άκρο σε άκρο, τελευταίες {{count}} εργασίες",
  "next.completed.selectPage": "Επιλογή όλων των εγγραφών αυτής της σελίδας",
  "next.completed.release": "Κυκλοφορία",
  "next.download.title": "Λήψη",
  "next.download.pending":
    "Οι λεπτομέρειες εμφανίζονται όταν ολοκληρωθεί η εργασία",
  "next.download.unrecorded":
    "Δεν καταγράφηκαν λεπτομέρειες για αυτή την εγγραφή",
  "next.download.layout": "Διάταξη",
  "next.download.layout.PLAIN": "Απλά αρχεία",
  "next.download.layout.ARCHIVE": "Αρχειοθήκες",
  "next.download.layout.MIXED": "Μικτή",
  "next.download.archives": "Αρχειοθήκες",
  "next.download.archivesShown": "Εμφανίζονται {{shown}} από {{count}}",
  "next.download.depth": "Βάθος",
  "next.download.volumes.one": "{{count}} τόμος",
  "next.download.volumes.other": "{{count}} τόμοι",
  "next.download.extracted": "Αποσυμπιέστηκε",
  "next.download.streamed": "Μέσω ροής",
  "next.download.gaveUp": "Εγκαταλείφθηκε",
  "next.download.encrypted": "Κρυπτογραφημένο",
  "next.download.encryptedHeaders": "Κρυπτογραφημένες κεφαλίδες",
  "next.download.passwordNeeded": "Απαιτείται κωδικός",
  "next.download.password.nzb": "Κωδικός: NZB",
  "next.download.password.api": "Κωδικός: API",
  "next.download.password.list": "Κωδικός: λίστα κωδικών",
  "next.download.recovery": "Ανάκτηση",
  "next.download.recoveryShown": "Εμφανίζονται {{shown}} από {{count}}",
  "next.download.setsShown": "Εμφανίζονται {{shown}} από {{count}} σύνολα",
  "next.download.recoverySet":
    "{{blocks}} μπλοκ · {{damaged}} κατεστραμμένα · {{repaired}} επιδιορθωμένα",
  "next.download.files": "Αρχεία",
  "next.download.articles": "Άρθρα",
  "next.download.missing": "Λείπουν",
  "next.download.failed": "Απέτυχαν",
  "next.download.posted": "Δημοσιεύτηκε",
  "next.download.groups": "Ομάδες",
  "next.download.kind.rar_store": "RAR",
  "next.download.kind.sevenz_store": "7z",
  "next.download.kind.zip": "ZIP",
  "next.download.kind.tar": "tar",
  "next.download.kind.stream_xz": "xz",
  "next.download.kind.stream_gz": "gzip",
  "next.download.kind.stream_bzip2": "bzip2",
  "next.download.kind.stream_zstd": "zstd",
  "next.download.kind.stream_brotli": "Brotli",
  "next.download.kind.stream_deflate": "Deflate",
  "next.download.kind.split": "Διαιρεμένο αρχείο",
  "next.download.kind.rar_engine": "RAR",
  "next.download.kind.sevenz_engine": "7z",
  "next.download.kind.zip_engine": "ZIP",
  "next.download.kind.par2": "PAR2",
  "next.download.kind.par3": "PAR3",
  "next.download.kind.sfv": "SFV",
  "next.download.kind.rar_recovery": "Τόμοι ανάκτησης RAR",
  "next.download.kind.rar_record": "Εγγραφή ανάκτησης RAR",
  "next.download.outcome.clean": "Χωρίς βλάβες",
  "next.download.outcome.repaired": "Επιδιορθώθηκε",
  "next.download.outcome.impossible": "Δεν επιδιορθώνεται",
  "next.download.outcome.waiting": "Σε αναμονή",
  "next.download.outcome.unread": "Δεν διαβάστηκε",
  "next.download.reason.compressed": "Συμπιεσμένο",
  "next.download.reason.tail_unreachable": "Το τέλος δεν είναι προσβάσιμο",
  "next.download.reason.encrypted_header": "Κρυπτογραφημένες κεφαλίδες",
  "next.download.reason.encrypted": "Κρυπτογραφημένο",
  "next.download.reason.unbounded_entry": "Άγνωστο μέγεθος εγγραφής",
  "next.download.reason.not_a_file": "Δεν είναι αρχείο",
  "next.download.reason.unrepairable": "Η βλάβη δεν επιδιορθώνεται",
  "next.download.reason.first_bytes_lost": "Χάθηκαν τα πρώτα byte",
  "next.download.reason.holds_breached":
    "Τα δεσμευμένα δεδομένα ξεπέρασαν το όριο",
  "next.download.reason.unsupported": "Δεν υποστηρίζεται",
  "next.download.reason.unmapped": "Τα μέλη δεν τοποθετήθηκαν",
  "next.download.reason.too_deep": "Υπερβολικό βάθος ένθεσης",
  "next.download.reason.invalid_archive": "Μη έγκυρη αρχειοθήκη",
  "next.download.reason.too_large": "Απαιτεί υπερβολική μνήμη",
  "next.download.reason.over_machine":
    "Απαιτεί περισσότερη μνήμη από όση έχει αυτό το μηχάνημα",
  "next.completed.outcome": "Αποτέλεσμα",
  "next.completed.done": "Ολοκλήρωση",
  "next.completed.freeOn": "{{volume}}: {{size}} ελεύθερα",
  "next.completed.freeAcross": "{{size}} ελεύθερα σε {{count}} τόμους",
  "next.completed.loadingBody": "Λήψη της σελίδας ιστορικού.",
  "next.completed.noMatchBody":
    "Καθαρίστε το φίλτρο ή επιλέξτε άλλο αποτέλεσμα.",
  "next.completed.items.one": "{{count}} στοιχείο",
  "next.completed.items.other": "{{count}} στοιχεία",
  "next.completed.dayTotal": "{{size}} ολοκληρώθηκαν",
  "next.completed.deleting": "Διαγραφή",
  "next.completed.took": "διήρκεσε {{span}}",
  "next.completed.deleteBody":
    "Η «Διαγραφή, διατήρηση αρχείων» αφαιρεί τις εγγραφές και αφήνει τα αρχεία τους στον δίσκο. Η «Διαγραφή» αφαιρεί και τα ληφθέντα αρχεία. Και οι δύο εκτελούνται στο παρασκήνιο· οι εγγραφές παραμένουν εδώ, κλειδωμένες, μέχρι να αφαιρεθούν.",
  "next.job.title": "Εργασία",
  "next.job.missingTitle": "Η εργασία δεν υπάρχει",
  "next.job.missingBody":
    "Διαγράφηκε από το ιστορικό ή ο σύνδεσμος δείχνει σε αναγνωριστικό που δεν έχει το Weaver.",
  "next.job.backToHistory": "Επιστροφή στο ιστορικό",
  "next.job.loadingBody": "Λήψη του στιγμιότυπου αυτής της εργασίας.",
  "next.job.outcomeFailed": "Απέτυχε — ημιτελής, δεν μετακινήθηκε τίποτα",
  "next.job.outcomePartial":
    "Μερική — παραδόθηκε εν μέρει, μετακινήθηκαν ολόκληρα αρχεία",
  "next.job.partial": "Μερική",
  "next.job.outcomeRepaired":
    "Ολοκληρώθηκε — επιδιορθώθηκε, μετακινήθηκε, εκτελέστηκαν σενάρια",
  "next.job.outcomeVerified":
    "Ολοκληρώθηκε — επαληθεύτηκε, μετακινήθηκε, εκτελέστηκαν σενάρια",
  "next.job.outcomeTorrent": "Ολοκληρώθηκε — ελέγχθηκε το hash κάθε κομματιού",
  "next.job.outcomeRunning": "{{status}} — {{percent}}% αυτής της εργασίας",
  "next.job.stopped": "Σταμάτησε {{time}} · {{reason}}",
  "next.job.stoppedReason":
    "η ροή επεξεργασίας δεν μπόρεσε να ολοκληρώσει αυτή την εργασία",
  "next.job.deliveredInPart": "Παραδόθηκε εν μέρει {{time}} · {{reason}}",
  "next.job.partialReason":
    "ορισμένα αρχεία δεν μπόρεσαν να παραδοθούν ολόκληρα",
  "next.job.finished": "Ολοκληρώθηκε {{time}}",
  "next.job.endToEnd": "{{span}} από άκρο σε άκρο",
  "next.job.repairedBeforeMoving": "επιδιορθώθηκε πριν από τη μετακίνηση",
  "next.job.verifiedWithoutRepair": "επαληθεύτηκε χωρίς επιδιόρθωση",
  "next.job.started": "Ξεκίνησε {{time}}",
  "next.job.remaining": "απομένουν {{duration}}",
  "next.job.copiedEvents.one": "Αντιγράφηκε {{count}} συμβάν στο πρόχειρο",
  "next.job.copiedEvents.other": "Αντιγράφηκαν {{count}} συμβάντα στο πρόχειρο",
  "next.job.report.stoppedScripts": "Η μετεπεξεργασία διακόπηκε",
  "next.job.report.resumed": "Συνεχίστηκε",
  "next.job.report.paused": "Σε παύση",
  "next.job.report.rerunning": "Επανεκτέλεση μετεπεξεργασίας",
  "next.job.report.requeued": "Μπήκε ξανά στην ουρά λήψης",
  "next.job.report.reprocessing": "Επανεπεξεργασία από όσα υπάρχουν στον δίσκο",
  "next.job.report.removed": "Αφαιρέθηκε από το ιστορικό",
  "next.job.report.cancelled": "Η λήψη ακυρώθηκε",
  "next.job.report.forgotten": "Η ταυτότητα διαγράφηκε",
  "next.job.reprocess": "Επανεπεξεργασία",
  "next.job.retryNoLimit": "Επανάληψη χωρίς όριο",
  "next.job.pipeline": "Ροή επεξεργασίας",
  "next.job.outputFiles": "Αρχεία εξόδου",
  "next.job.eventLog": "Αρχείο συμβάντων",
  "next.job.metadata": "Μεταδεδομένα",
  "next.job.statusId": "εργασία #{{id}}",
  "next.job.downloaded": "Ληφθέντα",
  "next.job.ofPosted": "από {{size}} που δημοσιεύτηκαν",
  "next.job.ofTotal": "από {{size}} συνολικά",
  "next.job.integrity": "Ακεραιότητα",
  "next.job.neverRecovered": "{{size}} δεν ανακτήθηκαν ποτέ",
  "next.job.noDamage": "κανένα κατεστραμμένο byte",
  "next.job.verifiesAfter": "επαλήθευση μετά τη λήψη",
  "next.job.currentRate": "Τρέχων ρυθμός",
  "next.job.averageDownloadSpeed": "Μέση ταχύτητα λήψης",
  "next.job.averageUploadSpeed": "Μέση ταχύτητα αποστολής",
  "next.job.network": "Δίκτυο",
  "next.job.editRoute": "Επεξεργασία διαδρομής",
  "next.job.enlargeFlow": "Μεγαλύτερη εμφάνιση της ροής συνδέσεων",
  "next.job.while.DOWNLOADING": "κατά τη λήψη",
  "next.job.while.REPAIRING": "κατά την επιδιόρθωση",
  "next.job.while.EXTRACTING": "κατά την αποσυμπίεση",
  "next.job.while.MOVING": "κατά τη μετακίνηση",
  "next.job.while.SENDING": "κατά την αποστολή στον κοινόχρηστο φάκελο",
  "next.job.thisPhase": "αυτή η φάση",
  "next.job.overDownloading": "σε {{span}} λήψης",
  "next.job.recovery": "Ανάκτηση",
  "next.job.saved": "Διασώθηκαν",
  "next.job.noSetPosted": "δεν δημοσιεύτηκε σύνολο ανάκτησης",
  "next.job.ofFetched": "από {{size}} που λήφθηκαν",
  "next.job.setSkipped": "το σύνολο par2 παραλείφθηκε",
  "next.job.noStages":
    "Δεν έχει ξεκινήσει ακόμα κανένα στάδιο — η ροή επεξεργασίας εμφανίζεται μόλις αναληφθεί η εργασία.",
  "next.job.nothingWritten": "δεν έχει γραφτεί τίποτα ακόμα",
  "next.job.fileCount.one": "{{count}} αρχείο",
  "next.job.fileCount.other": "{{count}} αρχεία",
  "next.job.filesAppear":
    "Τα αρχεία εμφανίζονται εδώ μόλις η εργασία φτάσει στον προορισμό της.",
  "next.job.copyPathTitle": "Αντιγραφή της πλήρους διαδρομής",
  "next.job.downloadNzb": "Λήψη NZB",
  "next.job.nzbSaved": "Το NZB αποθηκεύτηκε: {{name}}",
  "next.job.nzbFailed": "Δεν ήταν δυνατή η λήψη του NZB.",
  "next.support.report": "Αναφορά υποστήριξης",
  "next.support.copy": "Αντιγραφή",
  "next.support.copyReport": "Αντιγραφή αναφοράς υποστήριξης",
  "next.support.downloadJson": "Λήψη JSON",
  "next.support.copied":
    "Η αναφορά υποστήριξης αντιγράφηκε. Ονόματα, ομάδες και αναγνωριστικά μηνυμάτων παραλείπονται.",
  "next.support.copyBlocked":
    "Το πρόγραμμα περιήγησης απέκλεισε το πρόχειρο. Χρησιμοποιήστε τη «Λήψη JSON».",
  "next.support.saved": "Η αναφορά υποστήριξης αποθηκεύτηκε.",
  "next.support.failed":
    "Δεν ήταν δυνατή η δημιουργία της αναφοράς υποστήριξης.",
  "next.analyzer.note": "Ανάγνωση ενός NZB ή torrent χωρίς προσθήκη στην ουρά",
  "next.analyzer.noteNzb": "Ανάγνωση ενός NZB χωρίς προσθήκη στην ουρά",
  "next.analyzer.source": "NZB, torrent ή magnet",
  "next.analyzer.sourceNzb": "NZB",
  "next.analyzer.dropZone":
    "Αφήστε εδώ ένα .nzb, .nzb.gz ή .torrent ή κάντε κλικ για επιλογή",
  "next.analyzer.dropZoneNzb":
    "Αφήστε εδώ ένα .nzb ή .nzb.gz ή κάντε κλικ για επιλογή",
  "next.analyzer.magnet": "Σύνδεσμος magnet",
  "next.analyzer.analyze": "Ανάλυση",
  "next.analyzer.analyzing": "Ανάλυση…",
  "next.analyzer.failed": "Δεν ήταν δυνατή η ανάλυση του αρχείου.",
  "next.analyzer.magnetFailed":
    "Δεν ήταν δυνατή η ανάλυση του συνδέσμου magnet.",
  "next.analyzer.tooLarge": "Το αρχείο είναι μεγαλύτερο από {{size}}.",
  "next.analyzer.emptyTitle": "Δεν έχει αναλυθεί τίποτα ακόμα",
  "next.analyzer.emptyBody":
    "Η αναφορά παρουσιάζει τη δομή, τους tracker και τις ενδείξεις κινδύνου χωρίς ονόματα, διαδρομές, ομάδες, αναγνωριστικά μηνυμάτων ή passkey, οπότε μπορείτε να τη δημοσιεύσετε με ασφάλεια.",
  "next.analyzer.emptyBodyNzb":
    "Η αναφορά παρουσιάζει τη δομή και τις ενδείξεις κινδύνου χωρίς ονόματα, διαδρομές, ομάδες ή αναγνωριστικά μηνυμάτων, οπότε μπορείτε να τη δημοσιεύσετε με ασφάλεια.",
  "next.analyzer.report": "Αναφορά",
  "next.job.download": "Λήψη",
  "next.job.downloadFileTitle": "Λήψη: {{name}}",
  "next.job.openFileTitle": "Άνοιγμα: {{name}}",
  "next.job.fileSaving": "Αποθήκευση: {{name}}",
  "next.job.copiedPath": "Αντιγράφηκε η διαδρομή: {{name}}",
  "next.job.copy": "Αντιγραφή",
  "next.job.showMore": "Εμφάνιση περισσότερων",
  "next.job.fileRemoved": "Αφαιρέθηκε",
  "next.job.eventCount.one": "{{count}} συμβάν",
  "next.job.eventCount.other": "{{count}} συμβάντα",
  "next.job.copyAsText": "Αντιγραφή ως κείμενο",
  "next.job.copyLoadedEvents.one": "Αντιγράφει το {{count}} φορτωμένο συμβάν",
  "next.job.copyLoadedEvents.other":
    "Αντιγράφει τα {{count}} φορτωμένα συμβάντα",
  "next.job.noEvents":
    "Η μηχανή δεν έχει καταγράψει τίποτα για αυτή την εργασία.",
  "next.job.scriptRuns": "Εκτελέσεις σεναρίων",
  "next.job.scriptRunCount.one": "{{count}} εκτέλεση",
  "next.job.scriptRunCount.other": "{{count}} εκτελέσεις",
  "next.job.noScriptRuns": "Δεν έχουν καταγραφεί εκτελέσεις σεναρίων.",
  "next.job.scriptOutputShow": "Εμφάνιση διατηρημένης εξόδου",
  "next.job.scriptOutputExcerpt": "Εμφάνιση αποσπάσματος",
  "next.job.scriptOutputGone": "Η πλήρης έξοδος δεν διατηρείται πλέον.",
  "next.job.scriptOutputTruncated":
    "Διατηρήθηκαν μόνο τα τελευταία 32 KB της εξόδου.",
  "next.job.duplicateIdentity": "Ταυτότητα διπλοτύπου",
  "next.job.lifecycle": "Κύκλος ζωής",
  "next.job.normalised": "Κανονικοποιημένο",
  "next.job.group": "Ομάδα",
  "next.job.noGroup": "καμία σημασιολογική ομάδα",
  "next.job.forgetIdentity": "Διαγραφή ταυτότητας",
  "next.job.jobId": "Αναγνωριστικό εργασίας",
  "next.job.originalTitle": "Αρχικός τίτλος NZB",
  "next.job.originalTorrentName": "Αρχικό όνομα torrent",
  "next.job.providersUsed": "Πάροχοι που χρησιμοποιήθηκαν",
  "next.job.providersEmpty":
    "Δεν καταγράφηκε για αυτή την εργασία — είτε δεν έχει φτάσει τίποτα ακόμα είτε ολοκληρώθηκε πριν το Weaver αρχίσει να κρατά μετρητές ανά πάροχο.",
  "next.job.serverId": "Διακομιστής {{id}}",
  "next.job.articles.one": "{{count}} άρθρο",
  "next.job.articles.other": "{{count}} άρθρα",
  "next.job.bytes": "Byte",
  "next.job.payload": "Περιεχόμενο",
  "next.job.sizeOf": "{{done}} από {{total}}",
  "next.job.recoverySet": "Σύνολο ανάκτησης",
  "next.job.nonePosted": "δεν δημοσιεύτηκε κανένα",
  "next.job.unrecovered": "Δεν ανακτήθηκαν",
  "next.job.none": "κανένα",
  "next.job.deleteTitle": "Διαγραφή από το ιστορικό",
  "next.job.deleteBody":
    "Η εγγραφή αφαιρείται από το ιστορικό και τα αρχεία της παραμένουν στον δίσκο.",
  "next.job.cancelTitle": "Ακύρωση λήψης",
  "next.job.cancelBody":
    "Η λήψη σταματά και αφαιρείται από την ουρά. Τα μερικά δεδομένα καθαρίζονται ως συνήθως.",
  "next.job.forgetBody":
    "Το Weaver παύει να αναγνωρίζει αυτή την κυκλοφορία ως διπλότυπο οποιουδήποτε έχει ήδη δει. Μια μελλοντική λήψη της ίδιας κυκλοφορίας θα θεωρηθεί νέα.",
  "next.common.yes": "Ναι",
  "next.common.no": "Όχι",
  "next.monitoring.note": "πίεση ροής επεξεργασίας, πάροχοι, αποτυχίες",
  "next.monitoring.range": "Χρονικό εύρος",
  "next.monitoring.series.downloaded": "Ληφθέντα",
  "next.monitoring.series.committed": "Εγγεγραμμένα",
  "next.monitoring.series.decoded": "Αποκωδικοποιημένα",
  "next.monitoring.series.retried": "Με επανάληψη",
  "next.monitoring.series.download": "Λήψη",
  "next.monitoring.series.decodePending": "Αναμονή αποκωδικοποίησης",
  "next.monitoring.series.commitPending": "Αναμονή εγγραφής",
  "next.monitoring.failure.notFound": "Λείπουν από τον πάροχο",
  "next.monitoring.failure.decode": "Σφάλματα αποκωδικοποίησης",
  "next.monitoring.failure.crc": "Αναντιστοιχία δεδομένων",
  "next.monitoring.failure.permanent": "Οριστικές αποτυχίες",
  "next.monitoring.pipeline": "Ροή επεξεργασίας",
  "next.monitoring.active": "Ενεργή",
  "next.monitoring.idle": "Αδρανής",
  "next.monitoring.pipelineNote":
    "{{downloads}} λήψεις, {{repairs}} επιδιορθώσεις",
  "next.monitoring.peak": "μέγιστο {{value}} {{unit}} σε αυτή τη συνεδρία",
  "next.monitoring.noTraffic": "καμία κίνηση ακόμα",
  "next.monitoring.connections": "Συνδέσεις",
  "next.monitoring.providersActive.one": "{{count}} ενεργός πάροχος",
  "next.monitoring.providersActive.other": "{{count}} ενεργοί πάροχοι",
  "next.monitoring.decode": "Αποκωδικοποίηση",
  "next.monitoring.workers.one": "{{tier}} · {{count}} εργάτης",
  "next.monitoring.workers.other": "{{tier}} · {{count}} εργάτες",
  "next.monitoring.tierUnknown": "άγνωστη βαθμίδα αποκωδικοποιητή",
  "next.monitoring.writeQueue": "Ουρά εγγραφής",
  "next.monitoring.buffered": "{{unit}} στην ενδιάμεση μνήμη",
  "next.monitoring.sampled": "δείγμα κάθε 5 s · παράθυρο {{window}}",
  "next.monitoring.throughputNote":
    "byte ανά δευτερόλεπτο, ληφθέντα έναντι εγγεγραμμένων",
  "next.monitoring.segments": "Άρθρα",
  "next.monitoring.segmentsNote":
    "ληφθέντα, αποκωδικοποιημένα και επαναλήψεις ανά δευτερόλεπτο",
  "next.monitoring.depths": "Βάθος ουρών",
  "next.monitoring.depthsNote":
    "εκκρεμότητες σε λήψη, αποκωδικοποίηση και εγγραφή",
  "next.monitoring.providersNote":
    "φόρτος συνδέσεων, χρόνος απόκρισης και αποτυχίες",
  "next.monitoring.noProviders":
    "Δεν έχουν ρυθμιστεί πάροχοι — προσθέστε έναν στις Ρυθμίσεις → Πάροχοι.",
  "next.monitoring.roundTrip": "χρόνος απόκρισης",
  "next.monitoring.pinnedAddress":
    "διεύθυνση που χρησιμοποιούν οι νέες συνδέσεις",
  "next.monitoring.failuresSinceStart": "αποτυχίες από την εκκίνηση",
  "next.monitoring.connectionShare": "μερίδιο των ενεργών συνδέσεων",
  "next.monitoring.failures": "Αποτυχίες",
  "next.monitoring.failuresNote": "από τους μετρητές, από την εκκίνηση",
  "next.monitoring.usedPercent": "{{size}} σε χρήση · {{percent}}%",
  "next.monitoring.allowance": "επιτρεπόμενος όγκος {{size}}",
  "next.logs.buffered.one":
    "ζωντανή ροή · {{count}} γραμμή στην ενδιάμεση μνήμη",
  "next.logs.buffered.other":
    "ζωντανή ροή · {{count}} γραμμές στην ενδιάμεση μνήμη",
  "next.logs.search": "Αναζήτηση στα αρχεία καταγραφής",
  "next.logs.searchPlaceholder": "Αναζήτηση μηνύματος, στόχου, πεδίου",
  "next.logs.resumeTail": "Συνέχιση ροής",
  "next.logs.pauseTail": "Παύση ροής",
  "next.logs.all": "όλα",
  "next.logs.pausedNote": "σε παύση — κάντε κύλιση ελεύθερα",
  "next.logs.following": "παρακολούθηση νέων γραμμών",
  "next.logs.disconnected": "η ροή αποσυνδέθηκε",
  "next.logs.shown": "Εμφανίζονται {{shown}} από {{total}}",
  "next.logs.loadingBody": "Λήψη πρόσφατων γραμμών καταγραφής.",
  "next.logs.noMatch": "Καμία γραμμή δεν ταιριάζει σε αυτό το φίλτρο",
  "next.logs.noMatchBody": "Καθαρίστε την αναζήτηση ή επιλέξτε άλλο επίπεδο.",
  "next.logs.filter.label": "Επίπεδο καταγραφής",
  "next.logs.filter.preset.default": "Προεπιλογή",
  "next.logs.filter.preset.download": "Αποσφαλμάτωση λήψης",
  "next.logs.filter.preset.graphEngine": "Αποσφαλμάτωση μηχανής γράφου",
  "next.logs.filter.preset.everything": "Αποσφαλμάτωση όλων",
  "next.logs.filter.preset.custom": "Προσαρμοσμένο",
  "next.logs.filter.directives": "Οδηγίες φίλτρου",
  "next.logs.filter.apply": "Εφαρμογή",
  "next.logs.filter.note": "Μέχρι την επανεκκίνηση",
  "next.logs.filter.failed":
    "Δεν ήταν δυνατή η αλλαγή του επιπέδου καταγραφής: {{error}}",
  "next.system.note": "περιβάλλον εκτέλεσης, υλικό και αποθηκευτικός χώρος",
  "next.system.usedOf": "{{used}} από {{total}}",
  "next.system.copyFailed": "Δεν ήταν δυνατή η αντιγραφή στο πρόχειρο.",
  "next.system.copied": "Αντιγράφηκε",
  "next.system.copyReport": "Αντιγραφή για αναφορά σφάλματος",
  "next.system.collecting": "Συλλογή",
  "next.system.downloadDiagnostics": "Λήψη διαγνωστικών",
  "next.system.collectedAt": "συλλέχθηκε στις {{time}}",
  "next.system.unavailable": "Οι πληροφορίες συστήματος δεν είναι διαθέσιμες",
  "next.system.loadingBody": "Ανάγνωση των στοιχείων εκτέλεσης της υπηρεσίας.",
  "next.system.software": "Λογισμικό",
  "next.system.softwareNote": "v{{version}} · σε λειτουργία {{uptime}}",
  "next.system.version": "Έκδοση",
  "next.system.deployment": "Ανάπτυξη",
  "next.system.operatingSystem": "Λειτουργικό σύστημα",
  "next.system.database": "Βάση δεδομένων",
  "next.system.compute": "Υπολογιστική ισχύς",
  "next.system.computeNote": "αποκωδικοποιητής και CPU",
  "next.system.decoderTier": "Βαθμίδα αποκωδικοποιητή",
  "next.system.simd": "Ανιχνευμένο SIMD",
  "next.system.noneDetected": "δεν ανιχνεύθηκε",
  "next.system.cores": "Πυρήνες",
  "next.system.coresValue": "{{physical}} φυσικοί · {{logical}} λογικοί",
  "next.system.cpuQuota": "Ποσόστωση CPU του κοντέινερ",
  "next.system.notLimited": "Χωρίς όριο",
  "next.system.memory": "Μνήμη",
  "next.system.memoryNote": "κεντρικό σύστημα και κοντέινερ",
  "next.system.totalMemory": "Συνολική μνήμη",
  "next.system.availableAtStartup": "Διαθέσιμη κατά την εκκίνηση",
  "next.system.containerLimit": "Όριο κοντέινερ",
  "next.system.effectiveLimit": "Πραγματικό όριο",
  "next.system.articleCache": "Κρυφή μνήμη άρθρων σε χρήση",
  "next.system.primaryStorage": "Κύριος αποθηκευτικός χώρος",
  "next.system.primaryStorageNote": "μετρήθηκε κατά την εκκίνηση",
  "next.system.filesystem": "Σύστημα αρχείων",
  "next.system.storageClass": "Κατηγορία αποθήκευσης",
  "next.system.randomRead": "Μέτρηση τυχαίας ανάγνωσης",
  "next.system.volumes": "Τόμοι",
  "next.system.volumesNote": "ρυθμός εγγραφής κατά τη φόρτωση της σελίδας",
  "next.system.volumeNotMeasured": "δεν μετρήθηκε",
  "next.system.volumeTakes": "δέχεται {{rate}}",
  "next.system.volumeWriting": "εγγραφή {{rate}}",
  "next.system.volumeNotWriting": "χωρίς εγγραφή",
  "next.system.volumeBuffered": "{{size}} στην ενδιάμεση μνήμη",
  "next.system.volumeBufferedOf": "{{size}} από {{limit}} στην ενδιάμεση μνήμη",
  "next.system.noVolumes": "Δεν έχει γραφτεί τίποτα ακόμα.",
  "next.system.configuredStorage": "Ρυθμισμένος αποθηκευτικός χώρος",
  "next.system.configuredStorageNote":
    "οι διαδρομές αποκρύπτονται στις εξαγόμενες αναφορές",
  "next.system.noStorage": "Δεν έχουν ρυθμιστεί ακόμα θέσεις αποθήκευσης.",
  "next.system.storageFallback": "αποθηκευτικός χώρος",
  "next.settings.panel.general": "Γενικά",
  "next.settings.panel.servers": "Πάροχοι",
  "next.settings.panel.serversNote": "δοκιμάζονται με σειρά προτεραιότητας",
  "next.settings.panel.shares": "Κοινόχρηστοι φάκελοι SMB",
  "next.settings.panel.security": "Ασφάλεια",
  "next.settings.panel.rss": "RSS",
  "next.settings.panel.categories": "Κατηγορίες",
  "next.settings.panel.proxies": "Proxy",
  "next.settings.panel.schedules": "Χρονοπρογράμματα",
  "next.settings.panel.scripts": "Σενάρια",
  "next.settings.panel.scriptsConfiguration": "Διαμόρφωση",
  "next.settings.panel.scriptJobs": "Εργασίες",
  "next.settings.panel.secrets": "Μυστικά",
  "next.secrets.secret": "Μυστικό",
  "next.secrets.note":
    "Η τιμή φυλάσσεται κρυπτογραφημένη με το όνομά της και δεν εμφανίζεται ποτέ ξανά. Οι είσοδοι σεναρίων συνδέουν ένα μυστικό με το όνομά του, οπότε αν το αλλάξετε εδώ αλλάζει για κάθε εργασία που το χρησιμοποιεί.",
  "next.secrets.name": "Όνομα",
  "next.secrets.nameHelp":
    "Πώς επιλέγουν οι είσοδοι σεναρίων αυτό το μυστικό. Μοναδικό, χωρίς διάκριση πεζών-κεφαλαίων.",
  "next.secrets.nameInvalid": "Δώστε στο μυστικό ένα όνομα έως 128 byte.",
  "next.secrets.value": "Τιμή",
  "next.secrets.valueHelp":
    "Αποθηκεύεται κρυπτογραφημένη. Μετά την αποθήκευση δεν εμφανίζεται ποτέ ξανά.",
  "next.secrets.valueKeepHelp":
    "Αφήστε το κενό για να διατηρηθεί η αποθηκευμένη τιμή ή πληκτρολογήστε νέα για αντικατάσταση.",
  "next.secrets.valueSaved": "Αποθηκεύτηκε · αφήστε κενό για διατήρηση",
  "next.secrets.valueRequired": "Πληκτρολογήστε την τιμή που θα φυλαχτεί.",
  "next.secrets.usedBy": "Χρησιμοποιείται από",
  "next.secrets.unused": "Δεν χρησιμοποιείται",
  "next.secrets.updated": "Ενημερώθηκε",
  "next.secrets.empty": "Δεν υπάρχουν μυστικά ακόμα.",
  "next.secrets.add": "Προσθήκη μυστικού",
  "next.secrets.created": "Το μυστικό {{name}} δημιουργήθηκε",
  "next.secrets.saved": "Το μυστικό {{name}} αποθηκεύτηκε",
  "next.secrets.delete": "Διαγραφή μυστικού",
  "next.secrets.deleteBody":
    "Διαγραφή του μυστικού {{name}}; Αν κάποια εργασία το χρησιμοποιεί ακόμα, η διαγραφή δεν είναι δυνατή.",
  "next.secrets.deleted": "Το μυστικό {{name}} διαγράφηκε",
  "next.settings.panel.scriptRuns": "Εκτελέσεις",
  "next.settings.panel.watchFolder": "Φάκελος παρακολούθησης",
  "next.settings.panel.torrents": "Torrent",
  "next.settings.panel.torrentsNote": "seeding και σύνδεση",
  "next.settings.panel.i2p": "I2P",
  "next.settings.panel.backup": "Αντίγραφα ασφαλείας",
  "next.settings.beta": "Beta",
  "next.settings.unsaved": "Μη αποθηκευμένες αλλαγές",
  "next.settings.allSaved": "Όλες οι αλλαγές αποθηκεύτηκαν",
  "next.settings.dataDirectory": "Κατάλογος δεδομένων",
  "next.settings.search": "Αναζήτηση ρυθμίσεων",
  "next.settings.searchOpenPanel": "Άνοιγμα: {{panel}}",
  "next.settings.searchOpenNow": "Άνοιγμα τώρα",
  "next.settings.searchPanelPath": "{{group}} / {{panel}}",
  "next.settings.searchLoadingBody":
    "Αναζήτηση σε όλους τους πίνακες ρυθμίσεων.",
  "next.settings.revert": "Επαναφορά",
  "next.settings.discard": "Απόρριψη",
  "next.settings.keepEditing": "Συνέχεια επεξεργασίας",
  "next.settings.saveChanges": "Αποθήκευση αλλαγών",
  "next.settings.saved": "Αποθηκεύτηκε",
  "next.settings.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση αυτών των ρυθμίσεων.",
  "next.settings.noPanel": "Ο πίνακας ρυθμίσεων δεν υπάρχει",
  "next.settings.noPanelBody":
    "Επιλέξτε έναν από τη λίστα ρυθμίσεων στην πλοήγηση.",
  "next.settings.loadingBody": "Λήψη αυτών των ρυθμίσεων.",
  "next.settings.nothingHere": "Δεν υπάρχει τίποτα για ρύθμιση εδώ",
  "next.settings.noMatch": "Καμία ρύθμιση δεν ταιριάζει με «{{search}}»",
  "next.settings.nothingHereBody": "Αυτός ο πίνακας δεν έχει ακόμα ρυθμίσεις.",
  "next.settings.noMatchBody":
    "Δοκιμάστε άλλον όρο ή καθαρίστε την αναζήτηση για να δείτε αυτή τη σελίδα.",
  "next.settings.nothingConfigured": "Δεν έχει ρυθμιστεί τίποτα ακόμα.",
  "next.general.duplicateAction.accept": "Αποδοχή",
  "next.general.duplicateAction.warn": "Προειδοποίηση",
  "next.general.duplicateAction.pause": "Παύση",
  "next.general.duplicateAction.block": "Αποκλεισμός",
  "next.general.duplicate.strictActive": "Ίδια κυκλοφορία, υπάρχει ήδη",
  "next.general.duplicate.strictActiveHelp":
    "Ένα πανομοιότυπο NZB που λαμβάνεται τώρα ή ολοκληρώθηκε επιτυχώς.",
  "next.general.duplicate.strictFailed": "Ίδια κυκλοφορία, απέτυχε παλαιότερα",
  "next.general.duplicate.strictFailedHelp":
    "Ένα πανομοιότυπο NZB του οποίου η προηγούμενη προσπάθεια απέτυχε ή ακυρώθηκε.",
  "next.general.duplicate.layoutActive": "Ίδια διάταξη άρθρων, υπάρχει ήδη",
  "next.general.duplicate.layoutActiveHelp":
    "Ένα διαφορετικό NZB που περιέχει τα ίδια άρθρα με μια ενεργή ή ολοκληρωμένη εργασία.",
  "next.general.duplicate.layoutFailed":
    "Ίδια διάταξη άρθρων, απέτυχε παλαιότερα",
  "next.general.duplicate.layoutFailedHelp":
    "Ένα διαφορετικό NZB που περιέχει τα ίδια άρθρα με μια αποτυχημένη προσπάθεια.",
  "next.general.duplicate.articleSet": "Επικαλυπτόμενο σύνολο άρθρων",
  "next.general.duplicate.articleSetHelp":
    "Μερική επικάλυψη με κάτι που το Weaver έχει ήδη δει.",
  "next.general.duplicate.normalizedName": "Ίδιο κανονικοποιημένο όνομα",
  "next.general.duplicate.normalizedNameHelp":
    "Μια κυκλοφορία της οποίας το όνομα ταιριάζει αφού αφαιρεθούν πεζά-κεφαλαία, κενά και ετικέτες.",
  "next.general.language": "Γλώσσα",
  "next.general.languageHelp": "Ισχύει μόνο για αυτό το πρόγραμμα περιήγησης.",
  "next.shell.theme": "Θέμα",
  "next.shell.docs": "Τεκμηρίωση",
  "next.shell.social": "Κοινότητα",
  "next.appearance.title": "Εμφάνιση",
  "next.appearance.weaver": "Weaver",
  "next.appearance.terminal": "Τερματικό",
  "next.appearance.phosphor": "Φωσφόρος",
  "next.appearance.amber": "Κεχριμπάρι",
  "next.appearance.mode": "Λειτουργία",
  "next.appearance.light": "Φωτεινή",
  "next.appearance.dark": "Σκοτεινή",
  "next.appearance.system": "Συστήματος",
  "next.appearance.accent": "Χρώμα έμφασης",
  "next.appearance.default": "Προεπιλογή παλέτας",
  "next.appearance.teal": "Γαλαζοπράσινο",
  "next.appearance.blue": "Μπλε",
  "next.appearance.green": "Πράσινο",
  "next.appearance.violet": "Βιολετί",
  "next.appearance.rose": "Ροζ",
  "next.appearance.progress": "Χρώματα προόδου",
  "next.appearance.resetProgress": "Επαναφορά στην παλέτα",
  "next.appearance.stage.downloading": "Λήψη",
  "next.appearance.stage.paused": "Σε παύση",
  "next.appearance.stage.checking": "Επαλήθευση / επιδιόρθωση",
  "next.appearance.stage.copying": "Αντιγραφή",
  "next.appearance.stage.extracting": "Αποσυμπίεση",
  "next.appearance.stage.completed": "Ολοκληρώθηκε",
  "next.appearance.stage.failed": "Απέτυχε",
  "next.appearance.grey": "Γκρι",
  "next.appearance.cyan": "Κυανό",
  "next.appearance.indigo": "Λουλακί",
  "next.appearance.magenta": "Ματζέντα",
  "next.appearance.lime": "Λαχανί",
  "next.appearance.red": "Κόκκινο",
  "next.general.interface": "Διεπαφή",
  "next.general.updates": "Ενημερώσεις",
  "next.general.checkForUpdates": "Έλεγχος για ενημερώσεις",
  "next.general.checkForUpdatesHelp":
    "Το Weaver αναζητά νέα έκδοση κάθε έξι ώρες.",
  "next.general.checkNow": "Έλεγχος τώρα",
  "next.general.defaultApp": "Προεπιλεγμένη εφαρμογή για αρχεία .nzb",
  "next.general.defaultAppTorrents":
    "Προεπιλεγμένη εφαρμογή για .nzb, .torrent και συνδέσμους magnet",
  "next.general.makeDefault": "Ορισμός ως προεπιλογή",
  "next.general.checking": "Έλεγχος…",
  "next.general.updateFound": "Η v{{version}} είναι διαθέσιμη",
  "next.general.upToDate": "Ενημερωμένο · τελευταίος έλεγχος {{time}}",
  "next.general.notCheckedYet": "Δεν έχει ελεγχθεί ακόμα",
  "next.general.checkFailed": "Ο έλεγχος απέτυχε",
  "next.general.downloads": "Λήψεις",
  "next.general.retries": "Επαναλήψεις άρθρων",
  "next.general.attempts": "προσπάθειες",
  "next.general.propagationDelay": "Καθυστέρηση διάδοσης",
  "next.general.maxConcurrentNzbs": "Μέγιστος αριθμός ταυτόχρονων NZB",
  "next.general.maxConcurrentNzbsHelp":
    "Περιορίζει τα NZB του Usenet από την έναρξη έως την επιδιόρθωση, την αποσυμπίεση και την τελική ολοκλήρωση. Κοινό για όλους τους παρόχους.",
  "next.status.wait.nzb_slot": "Αναμονή για θέση NZB",
  "next.status.wait.disk_space": "Χαμηλός ελεύθερος χώρος δίσκου",
  "next.status.wait.disk_space_need":
    "Χαμηλός ελεύθερος χώρος: χρειάζονται {{need}}, ελεύθερα {{free}}",
  "next.status.wait.disk_space_unread":
    "Αναμονή για μέτρηση του δίσκου: χρειάζονται {{need}}",
  "next.status.wait.share_unreachable": "Αναμονή για τον κοινόχρηστο φάκελο",
  "next.status.wait.share_full": "Ο κοινόχρηστος φάκελος είναι γεμάτος",
  "next.status.wait.share_busy": "Ο κοινόχρηστος φάκελος είναι απασχολημένος",
  "next.status.wait.disk_too_small": "Πολύ μικρός δίσκος",
  "next.status.wait.disk_too_small_need":
    "Πολύ μικρός δίσκος: χρειάζονται {{need}}, χωράει {{most}}",
  "next.status.wait.disk_full": "Γεμάτος δίσκος: μόνο seeding",
  "next.status.wait.goal_met": "Ο στόχος seeding επιτεύχθηκε",
  "next.status.wait.fetch_trackers": "Ζητούνται peer από τους tracker",
  "next.status.wait.fetch_discovery": "Ζητούνται peer από tracker, DHT και LSD",
  "next.status.wait.fetch_waiting": "Κανένα peer από τους tracker",
  "next.status.wait.login_refused":
    "Αναμονή: ο διακομιστής {{server}} απέρριψε τη σύνδεση",
  "next.status.wait.connections_posting":
    "Αναμονή για σύνδεση: όλες χρησιμοποιούνται από αποστολές",
  "next.status.wait.byte_pressure":
    "Αναμονή: τα ληφθέντα δεδομένα γράφονται ακόμα",
  "next.status.wait.no_server": "Δεν έχει ρυθμιστεί διακομιστής",
  "next.status.wait.checkpoint": "Σε αναμονή από το σημείο επανεκκίνησής της",
  "next.status.diskShort": "Εγγραφή στον δίσκο",
  "next.status.diskWriting":
    "Εγγραφή στον δίσκο · {{waiting}} σε αναμονή σε {{volume}} · {{rate}}",
  "next.status.diskWaiting":
    "Εγγραφή στον δίσκο · {{waiting}} σε αναμονή σε {{volume}}",
  "next.status.diskLeft":
    "Εγγραφή στον δίσκο: απομένουν {{left}} για εγγραφή σε {{volume}}",
  "next.attention.slowDisk":
    "Ο δίσκος προορισμού είναι αργός: εγγραφή με {{rate}}",
  "next.attention.slowDiskUnmeasured": "Ο δίσκος προορισμού είναι αργός",
  "next.general.propagationDelayHelp":
    "Κρατά ένα νέο NZB για τόσο χρόνο πριν από την έναρξη, ώστε όλα τα άρθρα να έχουν φτάσει στους διακομιστές.",
  "next.general.seconds": "δευτερόλεπτα",
  "next.general.srrdb": "Αναζήτηση κυκλοφορίας στο SRRDB",
  "next.general.srrdbHelp":
    "Για συσκοτισμένα μέλη αρχειοθηκών, αποστέλλεται μόνο το άθροισμα ελέγχου CRC32 στο δημόσιο ευρετήριο SRRDB για ανάκτηση του ονόματος της κυκλοφορίας.",
  "next.general.unacceptableExtensions": "Μη αποδεκτές επεκτάσεις",
  "next.general.unacceptableExtensionsHelp":
    "Χωρισμένες με κόμμα. Τι συμβαίνει σε μια ολοκληρωμένη λήψη που περιέχει κάποια από αυτές ορίζεται από την παρακάτω ενέργεια.",
  "next.general.unwantedExtensionAction":
    "Ενέργεια για ανεπιθύμητες επεκτάσεις",
  "next.general.unwantedExtensionActionHelp":
    "Ένα αρχείο της λίστας δεν ανοίγει ποτέ ως αρχειοθήκη. Η «Αποτυχία εργασίας» απορρίπτει τη λήψη· η «Διαγραφή μόνο ανεπιθύμητων αρχείων» αφαιρεί αυτά τα αρχεία και παραδίδει τα υπόλοιπα ως μερική λήψη.",
  "next.general.unwantedExtensionAction.fail": "Αποτυχία εργασίας",
  "next.general.unwantedExtensionAction.delete":
    "Διαγραφή μόνο ανεπιθύμητων αρχείων",
  "next.archivePasswords.title": "Κωδικοί αρχειοθηκών",
  "next.archivePasswords.list": "Κωδικοί (ένας ανά γραμμή)",
  "next.archivePasswords.edit": "Επεξεργασία κωδικών",
  "next.archivePasswords.clearTitle": "Εκκαθάριση αποθηκευμένων κωδικών",
  "next.archivePasswords.clearBody":
    "Διαγραφή της αποθηκευμένης λίστας κωδικών; Δεν μπορεί να εμφανιστεί ούτε να επαναφερθεί.",
  "next.archivePasswords.file": "Αρχείο κωδικών",
  "next.archivePasswords.password": "Κωδικός αρχειοθήκης",
  "next.general.storage": "Αποθηκευτικός χώρος",
  "next.general.dataDirHelp":
    "Ορίζεται κατά την εκκίνηση της υπηρεσίας· εδώ βρίσκονται η βάση δεδομένων και οι προεπιλεγμένοι φάκελοι.",
  "next.general.workingDir": "Κατάλογος εργασίας",
  "next.general.workingDirHelp":
    "Εδώ συναρμολογούνται οι λήψεις πριν από τη μετεπεξεργασία. Αν μείνει κενό, χρησιμοποιείται ο κατάλογος δεδομένων.",
  "next.general.completeDir": "Κατάλογος ολοκληρωμένων",
  "next.general.completeDirHelp":
    "Μια κατηγορία χωρίς δικό της προορισμό παίρνει έναν φάκελο εδώ.",
  "next.general.cleanup": "Εκκαθάριση μετά την αποσυμπίεση",
  "next.general.cleanupHelp":
    "Διαγραφή αρχειοθηκών και αρχείων επιδιόρθωσης μόλις μια κυκλοφορία αποσυμπιεστεί επιτυχώς.",
  "next.general.deleteFailedJobFiles":
    "Διαγραφή ημιτελών αρχείων αποτυχημένων εργασιών κατά τη συντήρηση",
  "next.general.historyRetentionDays": "Διατήρηση ιστορικού (ημέρες)",
  "next.general.historyRetentionDaysHelp":
    "Οι παλαιότερες εγγραφές αφαιρούνται από το ιστορικό· τα αρχεία τους παραμένουν στον δίσκο. Το 0 διατηρεί το ιστορικό για πάντα.",
  "next.general.days": "ημέρες",
  "next.historyArchive.action": "Αρχειοθέτηση",
  "next.historyArchive.title": "Αρχειοθέτηση",
  "next.historyArchive.body":
    "Η αρχειοθέτηση διαγράφει από τον δίσκο τα ληφθέντα αρχεία αυτών των εγγραφών. Οι εγγραφές και τα NZB τους παραμένουν στο ιστορικό, με την ένδειξη «αρχειοθετημένο». Επηρεάζονται μόνο φάκελοι που δημιούργησε το Weaver. Αυτή η ενέργεια δεν αναιρείται.",
  "next.historyArchive.jobBody":
    "Η αρχειοθέτηση διαγράφει από τον δίσκο τα ληφθέντα αρχεία αυτής της εγγραφής. Η εγγραφή και το NZB της παραμένουν στο ιστορικό, με την ένδειξη «αρχειοθετημένο». Επηρεάζονται μόνο φάκελοι που δημιούργησε το Weaver. Αυτή η ενέργεια δεν αναιρείται.",
  "next.historyArchive.mark": "Αρχειοθετημένο",
  "next.historyArchive.queued.one":
    "{{count}} εγγραφή μπήκε στην ουρά αρχειοθέτησης",
  "next.historyArchive.queued.other":
    "{{count}} εγγραφές μπήκαν στην ουρά αρχειοθέτησης",
  "next.historyArchive.queuedPartial":
    "Μπήκαν στην ουρά αρχειοθέτησης {{done}} από {{total}}",
  "next.historyArchive.pending": "Αρχειοθέτηση",
  "next.historyArchive.failed": "Δεν αρχειοθετήθηκε",
  "next.historyArchive.notAccepted": "Δεν ήταν δυνατή η αρχειοθέτηση.",
  "next.historyArchive.alreadyArchived.one": "{{count}} ήδη αρχειοθετημένο",
  "next.historyArchive.alreadyArchived.other": "{{count}} ήδη αρχειοθετημένα",
  "next.historyArchive.more": "και {{count}} ακόμα",
  "next.historyArchive.unanswered.one":
    "{{count}} δεν στάλθηκε, παραμένει επιλεγμένο",
  "next.historyArchive.unanswered.other":
    "{{count}} δεν στάλθηκαν, παραμένουν επιλεγμένα",
  "next.historyArchive.outcome.ARCHIVED": "Αρχειοθετήθηκε",
  "next.historyArchive.outcome.ALREADY_GONE": "Δεν υπάρχει πλέον",
  "next.historyArchive.outcome.NOT_MANAGED": "Δεν το διαχειρίζεται το Weaver",
  "next.historyArchive.outcome.BUSY": "Απασχολημένο",
  "next.historyArchive.outcome.NOT_FOUND": "Δεν υπάρχει στο ιστορικό",
  "next.historyArchive.outcome.FAILED": "Απέτυχε",
  "next.historyArchive.outcome.NOT_FINISHED": "Δεν ολοκληρώθηκε",
  "next.general.duplicates": "Διπλότυπα",
  "next.general.duplicatesNote":
    "τι συμβαίνει όταν ένα νέο NZB ταιριάζει με κάτι που έχει δει το Weaver",
  "next.weekday.mon": "Δευτέρα",
  "next.weekday.tue": "Τρίτη",
  "next.weekday.wed": "Τετάρτη",
  "next.weekday.thu": "Πέμπτη",
  "next.weekday.fri": "Παρασκευή",
  "next.weekday.sat": "Σάββατο",
  "next.weekday.sun": "Κυριακή",
  "next.weekday.monShort": "Δευ",
  "next.weekday.tueShort": "Τρί",
  "next.weekday.wedShort": "Τετ",
  "next.weekday.thuShort": "Πέμ",
  "next.weekday.friShort": "Παρ",
  "next.weekday.satShort": "Σάβ",
  "next.weekday.sunShort": "Κυρ",
  "next.bandwidth.daily": "Ημερήσιο",
  "next.bandwidth.weekly": "Εβδομαδιαίο",
  "next.bandwidth.monthly": "Μηνιαίο",
  "next.bandwidth.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση των ρυθμίσεων εύρους ζώνης.",
  "next.bandwidth.allowance": "Επιτρεπόμενος όγκος",
  "next.bandwidth.resetAt": "Μηδενισμός στις",
  "next.bandwidth.resetDay": "Ημέρα μηδενισμού",
  "next.bandwidth.resetDayOfMonth": "Ημέρα του μήνα για μηδενισμό",
  "next.bandwidth.limits": "Όρια",
  "next.schedules.pause": "Παύση λήψεων",
  "next.schedules.resume": "Συνέχιση λήψεων",
  "next.schedules.setLimit": "Ορισμός ορίου ταχύτητας",
  "next.schedules.everyDay": "Κάθε μέρα",
  "next.schedules.trackDownloads": "Λήψεις",
  "next.schedules.trackWatchFolder": "Φάκελος παρακολούθησης",
  "next.schedules.trackSpeed": "Όριο ταχύτητας",
  "next.schedules.trackSplit": "Κατανομή εύρους ζώνης",
  "next.schedules.trackProfile": "Προφίλ υλικού",
  "next.schedules.time": "Ώρα",
  "next.schedules.days": "Ημέρες",
  "next.schedules.action": "Ενέργεια",
  "next.schedules.label": "Ετικέτα",
  "next.schedules.empty":
    "Δεν υπάρχουν χρονοπρογράμματα ακόμα. Το Weaver κάνει λήψη όποτε υπάρχει εργασία.",
  "next.schedules.add": "Προσθήκη χρονοπρογράμματος",
  "next.schedules.enabledAria": "Χρονοπρόγραμμα {{time}} ενεργό",
  "next.schedules.schedule": "Χρονοπρόγραμμα",
  "next.schedules.remove": "Αφαίρεση χρονοπρογράμματος",
  "next.schedules.when": "Πότε",
  "next.schedules.daysHelp":
    "Αφήστε όλες τις ημέρες ανενεργές για να εκτελείται κάθε μέρα.",
  "next.schedules.whatHappens": "Τι συμβαίνει",
  "next.schedules.speedLimitHelp": "Mebibyte ανά δευτερόλεπτο.",
  "next.schedules.labelHelp":
    "Προαιρετικό. Εμφανίζεται στον πίνακα ώστε ένα ζεύγος εγγραφών να διαβάζεται ως ένα χρονικό παράθυρο.",
  "next.schedules.labelPlaceholder": "Έναρξη εκτός αιχμής",
  "next.schedules.enabled": "Ενεργό",
  "next.schedules.removeBody":
    "Η ουρά διατηρεί την κατάσταση στην οποία βρίσκεται τώρα· τίποτα άλλο δεν αλλάζει.",
  "next.categories.nameRequired": "Μια κατηγορία χρειάζεται όνομα.",
  "next.categories.note": "κενός προορισμός σημαίνει τον φάκελο ολοκληρωμένων",
  "next.categories.name": "Όνομα",
  "next.categories.destination": "Προορισμός",
  "next.categories.aliases": "Εναλλακτικά ονόματα",
  "next.categories.empty":
    "Δεν υπάρχουν κατηγορίες ακόμα. Προσθέστε μία παρακάτω.",
  "next.categories.add": "Προσθήκη κατηγορίας",
  "next.categories.category": "Κατηγορία",
  "next.categories.remove": "Αφαίρεση κατηγορίας",
  "next.categories.nameHelp":
    "Πώς ονομάζουν αυτή την κατηγορία η ουρά, η πλευρική στήλη και ο indexer σας.",
  "next.categories.destinationHelp":
    "Αφήστε το κενό για να χρησιμοποιηθεί: {{path}}.",
  "next.categories.completedFolder": "ο φάκελος ολοκληρωμένων",
  "next.categories.namePlaceholder": "<όνομα>",
  "next.categories.aliasesHelp":
    "Ονόματα χωρισμένα με κόμμα που μπορεί να στείλει ένας indexer αντί για αυτό.",
  "next.categories.removeBody":
    "Οι λήψεις που έχουν ήδη καταχωριστεί στην κατηγορία {{name}} διατηρούν τον φάκελό τους· οι νέες καταλήγουν στον φάκελο ολοκληρωμένων.",
  "next.watchFolder.polling": "Περιοδικός έλεγχος",
  "next.watchFolder.live": "Ζωντανά",
  "next.watchFolder.folderRequired":
    "Επιλέξτε φάκελο πριν ενεργοποιήσετε την παρακολούθηση.",
  "next.watchFolder.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση του φακέλου παρακολούθησης.",
  "next.watchFolder.watching": "Παρακολούθηση",
  "next.watchFolder.watchingHelp":
    "Η ζωντανή λειτουργία χρησιμοποιεί συμβάντα του συστήματος αρχείων· ο περιοδικός έλεγχος ξαναδιαβάζει τον φάκελο ανά τακτά διαστήματα. Οι κοινόχρηστοι φάκελοι δικτύου συνήθως χρειάζονται περιοδικό έλεγχο.",
  "next.watchFolder.folder": "Φάκελος",
  "next.watchFolder.folderHelp":
    "Κάθε .nzb που τοποθετείται εδώ μπαίνει στην ουρά και μετά μετακινείται αλλού.",
  "next.watchFolder.pollInterval": "Διάστημα ελέγχου",
  "next.watchFolder.settleTime": "Χρόνος σταθεροποίησης",
  "next.watchFolder.settleTimeHelp":
    "Αναμονή τόσου χρόνου αφού σταματήσει να αλλάζει ένα αρχείο πριν διαβαστεί, ώστε να μη μπει ποτέ στην ουρά μισογραμμένο NZB.",
  "next.watchFolder.categoryFromSubfolder": "Κατηγορία από υποφάκελο",
  "next.watchFolder.categoryFromSubfolderHelp":
    "Ένα αρχείο στο watch/tv μπαίνει στην ουρά με την κατηγορία tv.",
  "next.watchFolder.pauseScanning": "Παύση σάρωσης",
  "next.watchFolder.lastScan": "Τελευταία σάρωση",
  "next.watchFolder.lastScanNote":
    "{{queued}} στην ουρά από {{found}} που βρέθηκαν",
  "next.watchFolder.filesFound": "Αρχεία που βρέθηκαν",
  "next.watchFolder.queued": "Σε ουρά",
  "next.watchFolder.problems": "Προβλήματα",
  "next.watchFolder.scanning": "Σάρωση…",
  "next.watchFolder.scanNow": "Σάρωση τώρα",
  "next.proxies.needsPrivateKey": "Το WireGuard χρειάζεται ιδιωτικό κλειδί.",
  "next.proxies.malformedPrivateKey":
    "Το ιδιωτικό κλειδί δεν μοιάζει με κλειδί WireGuard: 32 byte σε base64, ακριβώς όπως τα εμφανίζει το wg genkey.",
  "next.proxies.malformedPeerKey":
    "Το δημόσιο κλειδί του peer δεν μοιάζει με κλειδί WireGuard: 32 byte σε base64, ακριβώς όπως τα εμφανίζει το wg genkey.",
  "next.proxies.malformedPresharedKey":
    "Το προμοιραζόμενο κλειδί δεν μοιάζει με κλειδί WireGuard: 32 byte σε base64, ακριβώς όπως τα εμφανίζει το wg genkey.",
  "next.proxies.needsPeerKey":
    "Το WireGuard χρειάζεται το δημόσιο κλειδί του peer.",
  "next.proxies.needsAddress":
    "Το WireGuard χρειάζεται τουλάχιστον μία διεύθυνση διεπαφής, για παράδειγμα 10.6.0.2/32.",
  "next.proxies.configTooLarge":
    "Αυτή η διαμόρφωση είναι μεγαλύτερη από 64 KiB.",
  "next.proxies.configNotWireguard":
    "Αυτό δεν μοιάζει με διαμόρφωση WireGuard.",
  "next.proxies.configFilled": "Η φόρμα συμπληρώθηκε από τη διαμόρφωση.",
  "next.proxies.configPeers":
    "Αναφέρει {{count}} peer· διαβάστηκε μόνο το πρώτο.",
  "next.proxies.configIgnored":
    "Αγνοήθηκαν τα πεδία {{fields}}, που δεν τα χρησιμοποιεί ένα proxy σήραγγας.",
  "next.proxies.configNatpmpOn":
    "Η προώθηση θύρας (NAT-PMP) ενεργοποιήθηκε, όπως ορίζει το αρχείο.",
  "next.proxies.configNatpmpOff":
    "Το αρχείο δημιουργήθηκε χωρίς προώθηση θύρας (NAT-PMP), οπότε τα torrent σε αυτό το proxy δεν δέχονται εισερχόμενες συνδέσεις. Δημιουργήστε το ξανά με ενεργό NAT-PMP για να αλλάξει αυτό.",
  "next.proxies.configModerateNat":
    "Το αρχείο έχει ενεργό το Moderate NAT· όσο ισχύει, ο πάροχος δεν προωθεί καμία θύρα.",
  "next.proxies.nameRequired": "Ένα proxy χρειάζεται όνομα.",
  "next.proxies.hostRequired": "Ένα proxy χρειάζεται κεντρικό υπολογιστή.",
  "next.proxies.name": "Όνομα",
  "next.proxies.type": "Τύπος",
  "next.proxies.endpoint": "Τελικό σημείο",
  "next.proxies.host": "Κεντρικός υπολογιστής",
  "next.proxies.endpointHelp":
    "Λειτουργεί εδώ και μια επικολλημένη γραμμή Endpoint = host:port.",
  "next.proxies.port": "Θύρα",
  "next.proxies.timeout": "Χρονικό όριο",
  "next.proxies.enabled": "Ενεργό",
  "next.proxies.storedKeep": "Αποθηκευμένο. Αφήστε το κενό για να διατηρηθεί.",
  "next.proxies.optional": "Προαιρετικό.",
  "next.proxies.privateKey": "Ιδιωτικό κλειδί",
  "next.proxies.peerPublicKey": "Δημόσιο κλειδί peer",
  "next.proxies.presharedKey": "Προμοιραζόμενο κλειδί",
  "next.proxies.addresses": "Διευθύνσεις διεπαφής",
  "next.proxies.addressesHelp": "Μία ανά γραμμή, για παράδειγμα 10.6.0.2/32.",
  "next.dns.needsServer": "Προσθέστε τουλάχιστον έναν διακομιστή DNS.",
  "next.proxies.resolvedBy": "Επίλυση από",
  "next.dns.who": "Ποιος απαντά",
  "next.dns.who.PROXY": "Το proxy",
  "next.dns.server": "Διακομιστής DNS {{number}}",
  "next.dns.wire": "Πρωτόκολλο",
  "next.dns.address": "Διεύθυνση",
  "next.dns.tlsName": "Όνομα κεντρικού υπολογιστή πιστοποιητικού",
  "next.dns.tlsNameOptional":
    "Όνομα κεντρικού υπολογιστή πιστοποιητικού (προαιρετικό)",
  "next.dns.serverIp": "IP διακομιστή",
  "next.dns.serverIpHint":
    "IP διακομιστή (απαιτείται όταν το URL περιέχει όνομα κεντρικού υπολογιστή)",
  "next.dns.addServer": "Προσθήκη διακομιστή",
  "next.dns.trust": "DNSSEC",
  "next.dns.trust.AS_SENT": "DNSSEC ανενεργό",
  "next.dns.trust.VALIDATE": "DNSSEC ενεργό",
  "next.dns.tooMany": "Διατηρήστε το πολύ {{count}} διακομιστές DNS.",
  "next.dns.orderHelp":
    "Οι διακομιστές ερωτώνται με αυτή τη σειρά, από πάνω προς τα κάτω. Έως {{count}}.",
  "next.dns.badAddress":
    "Ο διακομιστής DNS {{number}} χρειάζεται διεύθυνση IP, με θύρα μόνο αν δεν είναι η συνηθισμένη.",
  "next.dns.badUrl":
    "Ο διακομιστής DNS {{number}} χρειάζεται διεύθυνση https:// με όνομα κεντρικού υπολογιστή και διαδρομή, όπως https://cloudflare-dns.com/dns-query.",
  "next.dns.dohNeedsAddress":
    "Διακομιστής DNS {{number}}: δώστε τη διεύθυνση IP στην οποία είναι προσβάσιμος αυτός ο κεντρικός υπολογιστής.",
  "next.dns.badTlsName":
    "Ο διακομιστής DNS {{number}} έχει όνομα TLS που δεν είναι έγκυρο όνομα κεντρικού υπολογιστή.",
  "next.dns.title": "DNS",
  "next.dns.note":
    "Αποθηκευμένες λίστες διακομιστών DNS και προφίλ. Ένα προφίλ ονόματος proxy εντοπίζει ένα proxy του οποίου η διεύθυνση είναι όνομα· επιλέγεται στον επεξεργαστή του proxy. Κάθε διαδρομή ακολουθεί ένα προφίλ διαδρομής, που επιλέγεται στον επεξεργαστή της. Μια αλλαγή ισχύει από την επόμενη αναζήτηση.",
  "next.dns.who.SYSTEM": "Το σύστημα",
  "next.dns.who.WEAVER": "Weaver",
  "next.dns.who.HOST": "Ο κεντρικός υπολογιστής",
  "next.dns.nameWhoHelp.SYSTEM":
    "Ο κεντρικός υπολογιστής αναζητά αυτό το proxy. Μέσα σε αλυσίδα, το αναζητά το proxy που το μεταφέρει.",
  "next.dns.profiles.hostName": "Κεντρικός υπολογιστής",
  "next.dns.whoHelp.SYSTEM":
    "Απαντά ο επιλυτής του ίδιου του κεντρικού υπολογιστή, όπως για οποιοδήποτε πρόγραμμα.",
  "next.dns.whoHelp.PROXY":
    "Στα proxy SOCKS5, HTTP και SSH παραδίδεται το όνομα. Σε proxy WireGuard ερωτώνται οι δικοί του διακομιστές DNS μέσω της σήραγγας.",
  "next.dns.whoHelp.WEAVER":
    "Το Weaver ρωτά τους διακομιστές μιας αποθηκευμένης λίστας, με τη σειρά.",
  "next.dns.list": "Λίστα διακομιστών",
  "next.dns.listChoose": "Επιλογή λίστας",
  "next.dns.listNew": "Νέα λίστα",
  "next.dns.listMissing": "Καμία λίστα",
  "next.dns.transit": "Διέλευση",
  "next.dns.transit.EGRESS": "Μέσω της εξόδου",
  "next.dns.transit.PROXY": "Μέσω του proxy",
  "next.dns.transitHelp":
    "Η επιλογή «Μέσω του proxy» ρωτά μέσω του τελευταίου κόμβου του ενεργού proxy του σκέλους. Ένα σκέλος ή μια βαθμίδα χωρίς proxy ρωτά από την έξοδό του.",
  "next.dns.systemFallback": "Ερώτηση στο σύστημα σε σκέλος χωρίς proxy",
  "next.dns.systemFallbackHelp":
    "Ανενεργό: μια διαδρομή με απευθείας σκέλος ή απευθείας εναλλακτική δεν μπορεί να χρησιμοποιήσει αυτό το προφίλ.",
  "next.dns.systemFallbackOn": "Σύστημα όπου δεν χρησιμοποιείται proxy",
  "next.dns.routeNeedsWireGuard":
    "Εδώ μπορούν να επικυρωθούν μόνο οι απαντήσεις ενός proxy WireGuard, οπότε κάθε σκέλος αυτής της διαδρομής πρέπει να καταλήγει σε proxy WireGuard, χωρίς απευθείας σκέλος ή απευθείας εναλλακτική.",
  "next.dns.routeNeedsProxy":
    "Αυτή η διαδρομή έχει απευθείας σκέλος ή απευθείας εναλλακτική, όπου το proxy δεν μπορεί να απαντήσει σε DNS. Ορίστε της proxy ή ενεργοποιήστε την «Ερώτηση στο σύστημα σε σκέλος χωρίς proxy» στο προφίλ.",
  "next.dns.routeNeedsTunnelDns":
    "Εδώ το proxy απαντά στα ερωτήματα DNS, αλλά αυτά τα proxy WireGuard δεν αναφέρουν διακομιστές DNS για τη σήραγγά τους: {{proxies}}. Προσθέστε σε καθένα τους διακομιστές DNS της σήραγγας.",
  "next.dns.wireShort.PLAIN": "Απλό",
  "next.dns.wireShort.TLS": "TLS",
  "next.dns.wireShort.HTTPS": "HTTPS",
  "next.dns.routeProfile": "DNS",
  "next.dns.lists.title": "Λίστες διακομιστών DNS",
  "next.dns.lists.count.one": "{{count}} λίστα",
  "next.dns.lists.count.other": "{{count}} λίστες",
  "next.dns.lists.name": "Όνομα",
  "next.dns.lists.servers": "Διακομιστές",
  "next.dns.lists.usedBy": "Χρησιμοποιείται από",
  "next.dns.lists.empty": "Δεν υπάρχουν λίστες διακομιστών ακόμα.",
  "next.dns.lists.add": "Προσθήκη λίστας διακομιστών",
  "next.dns.lists.section": "Λίστα διακομιστών",
  "next.dns.lists.save": "Αποθήκευση λίστας",
  "next.dns.lists.delete": "Διαγραφή λίστας",
  "next.dns.lists.deleteBody":
    "Διαγραφή της λίστας διακομιστών {{name}}; Μια λίστα που χρησιμοποιεί ακόμα κάποιο προφίλ δεν μπορεί να διαγραφεί.",
  "next.dns.lists.nameRequired": "Δώστε όνομα στη λίστα.",
  "next.dns.lists.serverCount.one": "{{count}} διακομιστής",
  "next.dns.lists.serverCount.other": "{{count}} διακομιστές",
  "next.dns.profiles.title": "Προφίλ διαδρομών",
  "next.dns.profiles.count.one": "{{count}} προφίλ",
  "next.dns.profiles.count.other": "{{count}} προφίλ",
  "next.dns.profiles.name": "Όνομα",
  "next.dns.profiles.setting": "Ρύθμιση",
  "next.dns.profiles.routes": "Διαδρομές",
  "next.dns.profiles.routeCount.one": "{{count}} διαδρομή",
  "next.dns.profiles.routeCount.other": "{{count}} διαδρομές",
  "next.dns.profiles.empty": "Δεν υπάρχουν προφίλ DNS ακόμα.",
  "next.dns.profiles.add": "Προσθήκη προφίλ διαδρομής",
  "next.dns.profiles.section": "Προφίλ",
  "next.dns.profiles.save": "Αποθήκευση προφίλ",
  "next.dns.profiles.delete": "Διαγραφή προφίλ",
  "next.dns.profiles.deleteBody":
    "Διαγραφή του προφίλ DNS {{name}}; Ένα προφίλ που ακολουθεί ακόμα κάποια διαδρομή δεν μπορεί να διαγραφεί.",
  "next.dns.profiles.nameRequired": "Δώστε όνομα στο προφίλ.",
  "next.dns.profiles.builtIn": "Ενσωματωμένο",
  "next.dns.nameWhoHelp.WEAVER":
    "Το Weaver ρωτά τους διακομιστές μιας αποθηκευμένης λίστας, με τη σειρά, από την έξοδο.",
  "next.dns.nameProfiles.deleteBody":
    "Διαγραφή του προφίλ DNS {{name}}; Ένα προφίλ που χρησιμοποιεί ακόμα κάποιο proxy δεν μπορεί να διαγραφεί.",
  "next.dns.nameProfiles.add": "Προσθήκη προφίλ ονόματος proxy",
  "next.dns.nameProfiles.title": "Προφίλ ονομάτων proxy",
  "next.dns.profiles.inUseByBoth":
    "Αυτές οι διαδρομές ακολουθούν ακόμα αυτό το προφίλ: {{routes}}. Αυτά τα proxy το χρησιμοποιούν ακόμα για να βρουν τη διεύθυνσή τους: {{proxies}}. Επιλέξτε πρώτα άλλο προφίλ για αυτά.",
  "next.dns.profiles.inUseByProxies":
    "Αυτά τα proxy χρησιμοποιούν ακόμα αυτό το προφίλ για να βρουν τη διεύθυνσή τους: {{proxies}}. Επιλέξτε πρώτα άλλο προφίλ για αυτά.",
  "next.dns.profiles.proxyCount.other": "{{count}} proxy",
  "next.dns.profiles.proxyCount.one": "{{count}} proxy",
  "next.dns.profiles.proxies": "Proxy",
  "next.dns.test.action": "Έλεγχος δυνατοτήτων",
  "next.dns.test.title": "Έλεγχος διακομιστών DNS",
  "next.dns.test.dnssec": "DNSSEC",
  "next.dns.test.server": "Διακομιστής",
  "next.dns.test.caption": "Ελέγχθηκε μέσω {{route}}",
  "next.dns.test.pending": "Σε εκκρεμότητα",
  "next.dns.test.supported": "υποστηρίζεται",
  "next.dns.test.unsupported": "δεν υποστηρίζεται",
  "next.dns.test.ownWire": "το πρωτόκολλο που χρησιμοποιεί αυτή η γραμμή",
  "next.dns.test.signaturesValidated": "Οι υπογραφές επικυρώθηκαν",
  "next.proxies.tunnelDns": "Διακομιστές DNS",
  "next.proxies.tunnelDnsHelp":
    "Οι διακομιστές DNS της ίδιας της σήραγγας, μία διεύθυνση IP ανά γραμμή. Απαντούν όταν το προφίλ DNS μιας διαδρομής ορίζει ότι απαντά το proxy.",
  "next.proxies.tunnelDnsBad":
    "Οι διακομιστές DNS της σήραγγας πρέπει να είναι διευθύνσεις IP.",
  "next.proxies.dnsProfileNumber": "Προφίλ DNS #{{id}}",
  "next.proxies.dnsProfileDetail": "Εντοπίζεται με {{name}}",
  "next.proxies.dnsProfileHelp":
    "Χρησιμοποιείται για την αναζήτηση της διεύθυνσης αυτού του proxy όταν είναι όνομα.",
  "next.proxies.dnsProfile": "Εντοπισμός αυτού του proxy με",
  "next.proxies.mtuHelp": "Αν μείνει κενό, χρησιμοποιείται {{value}}.",
  "next.proxies.keepalive": "Keepalive",
  "next.proxies.keepaliveHelp":
    "Αν μείνει κενό, χρησιμοποιούνται {{seconds}} δευτερόλεπτα· το 0 το απενεργοποιεί.",
  "next.proxies.natpmp": "Προώθηση θύρας NAT-PMP",
  "next.proxies.forwardedPort": "Προωθημένη θύρα",
  "next.proxies.i2pMode": "Δρομολογητής",
  "next.proxies.i2pModeExternal": "Εξωτερικός",
  "next.proxies.i2pModeBuiltIn": "Ενσωματωμένος",
  "next.i2p.shared": "Κοινόχρηστος δρομολογητής I2P",
  "next.i2p.list": "Αρχική λίστα I2P",
  "next.i2p.outboundOnly": "Μόνο εξερχόμενες",
  "next.i2p.issue.unknownSource": "Η πηγή δεν γίνεται πλέον αποδεκτή",
  "next.i2p.issue.routeDown": "Η διαδρομή δεν είναι διαθέσιμη",
  "next.i2p.issue.name": "Η επίλυση ονόματος απέτυχε",
  "next.i2p.issue.noSuchName": "Το όνομα δεν υπάρχει",
  "next.i2p.issue.noAddress": "Το όνομα δεν έχει διεύθυνση",
  "next.i2p.issue.lookupTimedOut": "Η επίλυση ονόματος έληξε",
  "next.i2p.issue.notValidated": "Η επικύρωση DNSSEC του ονόματος απέτυχε",
  "next.i2p.issue.addressRefused": "Η διεύθυνση απορρίφθηκε",
  "next.i2p.issue.addressFamily": "Καμία διεύθυνση σε ενεργή οικογένεια IP",
  "next.i2p.issue.connect": "Αδυναμία σύνδεσης",
  "next.i2p.issue.certificate": "Το πιστοποιητικό TLS απορρίφθηκε",
  "next.i2p.issue.status": "Μη αναμενόμενη κατάσταση HTTP",
  "next.i2p.issue.redirected": "Η ανακατεύθυνση απορρίφθηκε",
  "next.i2p.issue.tooLarge": "Το αρχείο υπερβαίνει τα 512 KiB",
  "next.i2p.issue.read": "Αδυναμία ανάγνωσης αρχείου",
  "next.i2p.issue.expired": "Το αρχείο SU3 έληξε",
  "next.i2p.issue.stale": "Οι εγγραφές δρομολογητών είναι παρωχημένες",
  "next.i2p.issue.wrongSigner": "Ο υπογράφων του SU3 δεν είναι έμπιστος",
  "next.i2p.issue.invalidEnvelope": "Μη έγκυρο αρχείο ή υπογραφή SU3",
  "next.i2p.issue.invalidArchive": "Μη έγκυρο αρχείο reseed",
  "next.i2p.issue.limit": "Το αρχείο υπερβαίνει το όριο μεγέθους ή εγγραφών",
  "next.i2p.issue.empty": "Καμία χρήσιμη εγγραφή δρομολογητή",
  "next.i2p.issue.duplicate": "Καμία νέα εγγραφή δρομολογητή",
  "next.i2p.fetchList": "Λήψη υπογεγραμμένης λίστας από το GitHub",
  "next.i2p.proposedList": "Χρήση της ενσωματωμένης αρχικής λίστας",
  "next.i2p.editSources": "Επεξεργασία πηγών HTTPS ή χρήση τοπικού αρχείου SU3",
  "next.i2p.httpsLines": "Πηγές HTTPS, ένα URL ανά γραμμή",
  "next.i2p.dnsHelp":
    "Αποθηκεύστε το ίδιο προσαρμοσμένο προφίλ DNS στον μεσολαβητή και τον δρομολογητή πριν από την εισαγωγή.",
  "next.i2p.signers": "Έμπιστοι υπογράφοντες",
  "next.i2p.names": "Τοπικά ονόματα I2P",
  "next.i2p.nameAdd": "Προστέθηκε",
  "next.i2p.nameUpdate": "Ενημερώθηκε",
  "next.i2p.nameSame": "Αμετάβλητο",
  "next.i2p.nameKeptEdited": "Η επεξεργασία διατηρείται",
  "next.i2p.nameKeptRemoved": "Η αφαίρεση διατηρείται",
  "next.i2p.trust":
    "Έλεγξα ανεξάρτητα το αρχείο. Αντικατάσταση όλων των πηγών και υπογραφόντων και ενημέρωση των ονομάτων της λίστας.",
  "next.i2p.invalid": "Επιλέξτε έγκυρη λίστα JSON UTF-8 έως 1 MiB.",
  "next.i2p.revoke": "Κατάργηση πηγών και υπογραφόντων",
  "next.i2p.routers": "Γνωστοί δρομολογητές",
  "next.i2p.sockets": "Αποθηκευμένο όριο υποδοχών",
  "next.i2p.addresses": "Διευθύνσεις I2P",
  "next.i2p.reachability": "Προσβασιμότητα",
  "next.i2p.published": "Δημοσιευμένος",
  "next.i2p.firewalled": "Πίσω από τείχος προστασίας",
  "next.i2p.endpoint": "Δημόσια IP και θύρα",
  "next.i2p.rebind": "Νέα σύνδεση με την τρέχουσα διαδρομή",
  "next.i2p.relay": "Αναμετάδοση",
  "next.i2p.drain": "Αναμονή τερματισμού",
  "next.i2p.clearRouters": "Εκκαθάριση γνωστών δρομολογητών",
  "next.i2p.clearHistory": "Εκκαθάριση ιστορικού δρομολογητή",
  "next.i2p.resetIdentity": "Επαναφορά ταυτότητας και θύρας",
  "next.i2p.status": "Κατάσταση",
  "next.i2p.resources": "Όρια και πόροι",
  "next.i2p.network": "Διευθύνσεις και προσβασιμότητα",
  "next.i2p.maintenance": "Συντήρηση",
  "next.proxies.i2pTunnels": "Σήραγγες I2P",
  "next.proxies.i2pInboundQuantity": "Εισερχόμενες σήραγγες",
  "next.proxies.i2pOutboundQuantity": "Εξερχόμενες σήραγγες",
  "next.proxies.i2pInboundLength": "Εισερχόμενα άλματα",
  "next.proxies.i2pOutboundLength": "Εξερχόμενα άλματα",
  "next.proxies.i2pInboundVariance": "Διακύμανση εισερχόμενων αλμάτων",
  "next.proxies.i2pOutboundVariance": "Διακύμανση εξερχόμενων αλμάτων",
  "next.proxies.username": "Όνομα χρήστη",
  "next.proxies.password": "Κωδικός πρόσβασης",
  "next.proxies.sshKeyHelp": "Κλειδιά Ed25519 ή ML-DSA (ssh-mldsa44-ed25519).",
  "next.proxies.passphrase": "Φράση πρόσβασης κλειδιού",
  "next.proxies.connection": "Σύνδεση",
  "next.proxies.tunnel": "Σήραγγα",
  "next.proxies.credentials": "Διαπιστευτήρια",
  "next.proxies.secretsNote": "τα μυστικά αποθηκεύονται μόνο για εγγραφή",
  "next.proxies.lastTest": "Τελευταίος έλεγχος",
  "next.proxies.empty": "Δεν υπάρχουν proxy. Οι πάροχοι συνδέονται απευθείας.",
  "next.proxies.add": "Προσθήκη proxy",
  "next.proxies.testVia": "Έλεγχος",
  "next.proxies.proxy": "Proxy",
  "next.proxies.remove": "Αφαίρεση proxy",
  "next.proxies.forgetHostKey": "Διαγραφή κλειδιού κεντρικού υπολογιστή",
  "next.proxies.configLabel": "Διαμόρφωση WireGuard",
  "next.proxies.wgStart": "Ρύθμιση από",
  "next.proxies.wgUpload": "Μεταφόρτωση αρχείου",
  "next.proxies.wgPaste": "Επικόλληση ακατέργαστης διαμόρφωσης",
  "next.proxies.wgManual": "Χειροκίνητη εισαγωγή στοιχείων",
  "next.proxies.wgDropZone":
    "Αφήστε εδώ ένα αρχείο διαμόρφωσης ή κάντε κλικ για επιλογή",
  "next.proxies.parse": "Ανάλυση",
  "next.proxies.configUnreadable":
    "Δεν ήταν δυνατή η ανάγνωση αυτού του αρχείου.",
  "next.proxies.configMissing":
    "Το πεδίο {{key}} λείπει από την ενότητα [{{section}}].",
  "next.proxies.configBadKey":
    "Το πεδίο {{key}} δεν περιέχει κλειδί WireGuard.",
  "next.proxies.configBadEndpoint": "Το Endpoint δεν έχει τη μορφή host:port.",
  "next.proxies.configBadNumber": "Το πεδίο {{key}} δεν είναι αριθμός.",
  "next.proxies.removeBody":
    "Ό,τι δρομολογείται μέσω αυτού του proxy περνά στην επόμενη διαδρομή του ή σε απευθείας σύνδεση, όταν επιτρέπεται.",
  "next.proxies.forgetKey": "Διαγραφή κλειδιού",
  "next.proxies.forgetBody":
    "Η επόμενη σύνδεση θα εμπιστευτεί όποιο κλειδί παρουσιάσει ο κεντρικός υπολογιστής. Κάντε το μόνο όταν γνωρίζετε ότι ο κεντρικός υπολογιστής στήθηκε ξανά.",
  "next.security.mode.required":
    "Απαιτείται σύνδεση για κάθε πρόγραμμα περιήγησης",
  "next.security.mode.exceptTrusted":
    "Απαιτείται σύνδεση, εκτός από αξιόπιστα δίκτυα",
  "next.security.mode.noLogin": "Χωρίς σύνδεση (μόνο αυτό το μηχάνημα)",
  "next.security.scope.read": "Μόνο ανάγνωση",
  "next.security.scope.control": "Έλεγχος της ουράς",
  "next.security.scope.admin": "Πλήρης διαχείριση",
  "next.security.listenSaved":
    "Η διεύθυνση ακρόασης αποθηκεύτηκε — επανεκκινήστε το Weaver για να εφαρμοστεί",
  "next.security.listenCleared":
    "Η διεύθυνση ακρόασης καθαρίστηκε — το Weaver επιστρέφει σε αυτό το μηχάνημα στην επόμενη επανεκκίνηση",
  "next.security.policyApplied": "Η πολιτική πρόσβασης εφαρμόστηκε",
  "next.security.passwordsMismatch": "Οι δύο κωδικοί δεν ταιριάζουν.",
  "next.security.credentialsRequired":
    "Απαιτούνται και όνομα χρήστη και κωδικός πρόσβασης.",
  "next.security.keyNameRequired":
    "Ονομάστε το κλειδί με βάση αυτό που θα το χρησιμοποιεί.",
  "next.security.keyCreateFailed": "Δεν ήταν δυνατή η δημιουργία του κλειδιού.",
  "next.security.listenAddress": "Διεύθυνση ακρόασης",
  "next.security.listenHelp":
    "Το Weaver απαντά από προεπιλογή στη 127.0.0.1, στην οποία έχει πρόσβαση μόνο αυτό το μηχάνημα. Χρησιμοποιήστε 0.0.0.0 για όλες τις διεπαφές. Ισχύει από την επόμενη επανεκκίνηση.",
  "next.security.listenPinnedHelp":
    "Ορίζεται από τη μεταβλητή {{variable}} στο περιβάλλον του Weaver· αλλάξτε τη στην ανάπτυξή σας.",
  "next.security.listenPlaceholder": "{{address}} (προεπιλογή)",
  "next.security.browserAccess": "Πρόσβαση από πρόγραμμα περιήγησης",
  "next.security.accessPinnedHelp":
    "Ελέγχεται από τη μεταβλητή {{variable}} στο περιβάλλον του Weaver.",
  "next.security.accessHelp":
    "Ποιος μπορεί να χρησιμοποιεί τη διεπαφή web χωρίς σύνδεση.",
  "next.security.trustedNetworks": "Αξιόπιστα δίκτυα",
  "next.security.trustedNetworksHelp":
    "Ένα CIDR ανά γραμμή. Τα προγράμματα περιήγησης μέσα σε αυτά τα εύρη παρακάμπτουν τη σύνδεση.",
  "next.security.mcpEnabled": "Να επιτρέπεται ο διακομιστής MCP",
  "next.security.mcpEnabledHelp":
    "Επιτρέπει σε agents με κλειδί API να εκτελούν τις λειτουργίες των δεξιοτήτων διαχειριστή στο /mcp.",
  "next.security.signIn": "Σύνδεση",
  "next.security.signedInAs": "σύνδεση ως {{name}}",
  "next.security.notConfigured": "δεν έχει ρυθμιστεί",
  "next.security.requireLogin": "Απαίτηση σύνδεσης",
  "next.security.requireLoginOffHelp":
    "Όποιος έχει πρόσβαση στο Weaver έχει πλήρη δικαιώματα διαχείρισης.",
  "next.security.changePassword": "Αλλαγή κωδικού πρόσβασης",
  "next.security.turnOff": "Απενεργοποίηση",
  "next.security.setUpLogin": "Ρύθμιση σύνδεσης",
  "next.security.networkAccess": "Πρόσβαση δικτύου",
  "next.security.apiKeys": "Κλειδιά API",
  "next.security.keysNote":
    "εμφανίζονται μία φορά, τη στιγμή που δημιουργούνται",
  "next.security.name": "Όνομα",
  "next.security.scope": "Εύρος",
  "next.security.created": "Δημιουργήθηκε",
  "next.security.lastUsed": "Τελευταία χρήση",
  "next.security.keysEmpty":
    "Δεν υπάρχουν κλειδιά API. Το Sonarr, το Radarr και η πρόσοψη NZBGet χρειάζονται από ένα.",
  "next.security.addKey": "Προσθήκη κλειδιού API",
  "next.security.never": "ποτέ",
  "next.security.revoke": "Ανάκληση",
  "next.security.exposedWarning":
    "Μετά την επόμενη επανεκκίνηση το Weaver θα είναι προσβάσιμο και έξω από αυτό το μηχάνημα, ενώ δεν έχει ρυθμιστεί σύνδεση.",
  "next.security.appliesImmediately": "ισχύει αμέσως",
  "next.security.turnOnLogin": "Ενεργοποίηση σύνδεσης",
  "next.security.administrator": "Διαχειριστής",
  "next.security.username": "Όνομα χρήστη",
  "next.security.password": "Κωδικός πρόσβασης",
  "next.security.repeatPassword": "Επανάληψη κωδικού πρόσβασης",
  "next.security.currentPassword": "Τρέχων κωδικός πρόσβασης",
  "next.security.newPassword": "Νέος κωδικός πρόσβασης",
  "next.security.repeatNewPassword": "Επανάληψη νέου κωδικού πρόσβασης",
  "next.security.newKey": "Νέο κλειδί API",
  "next.security.newKeyNote": "θα το δείτε μόνο μία φορά",
  "next.security.createKey": "Δημιουργία κλειδιού",
  "next.security.key": "Κλειδί",
  "next.security.scopeHelp":
    "Η Ανάγνωση βλέπει την ουρά· ο Έλεγχος μπορεί να προσθέτει και να αφαιρεί εργασίες· η Διαχείριση μπορεί να αλλάζει ρυθμίσεις.",
  "next.security.keyCreated": "Το κλειδί API δημιουργήθηκε",
  "next.security.copied": "Αντιγράφηκε",
  "next.security.copyFailed": "Η αντιγραφή απέτυχε· πατήστε Ctrl+C ή ⌘C",
  "next.security.copyKey": "Αντιγραφή κλειδιού",
  "next.security.done": "Τέλος",
  "next.security.copyNow":
    "Αντιγράψτε το τώρα. Το Weaver αποθηκεύει μόνο ένα hash του, οπότε δεν μπορεί να εμφανιστεί ξανά.",
  "next.security.apiKey": "Κλειδί API",
  "next.security.turnOffTitle": "Απενεργοποίηση της σύνδεσης",
  "next.security.turnOffLogin": "Απενεργοποίηση σύνδεσης",
  "next.security.turnOffBody":
    "Όποιος έχει πρόσβαση στο Weaver θα έχει πλήρη δικαιώματα διαχείρισης χωρίς σύνδεση.",
  "next.security.revokeTitle": "Ανάκληση κλειδιού API",
  "next.security.revokeKey": "Ανάκληση κλειδιού",
  "next.security.revokeBody":
    "Ό,τι χρησιμοποιεί ακόμα το κλειδί {{name}} θα σταματήσει να λειτουργεί αμέσως.",
  "next.security.thisKey": "αυτό",
  "next.security.checkTitle": "Επιβεβαιώστε τον κωδικό σας",
  "next.security.checkNote": "ζητείται μία φορά ανά 15 λεπτά",
  "next.security.checkCancel": "Ακύρωση",
  "next.security.checkContinue": "Συνέχεια",
  "next.security.checking": "Έλεγχος…",
  "next.security.checkBusy":
    "Πάρα πολλές προσπάθειες. Περιμένετε λίγο και δοκιμάστε ξανά.",
  "next.security.checkFailed": "Αυτός ο κωδικός δεν είναι σωστός.",
  "next.security.checkUnreachable":
    "Δεν ήταν δυνατή η επικοινωνία με το Weaver για τον έλεγχο του κωδικού.",
  "next.security.passwordHelp":
    "Η αλλαγή του κωδικού αποσυνδέει όλες τις συνεδρίες.",
  "next.security.signOutEverywhere": "Αποσύνδεση παντού",
  "next.security.signOutEverywhereTitle":
    "Αποσύνδεση όλων των προγραμμάτων περιήγησης",
  "next.security.signOutEverywhereBody":
    "Κάθε πρόγραμμα περιήγησης συνδεδεμένο στο Weaver, μαζί και αυτό, αποσυνδέεται και πρέπει να συνδεθεί ξανά. Τα κλειδιά API εξακολουθούν να λειτουργούν.",
  "next.security.signOutEverywhereFailed":
    "Το Weaver δεν μπόρεσε να αποσυνδέσει τις άλλες συνεδρίες. Δοκιμάστε ξανά.",
  "next.security.listeningNow": "Τρέχουσα ακρόαση",
  "next.security.listenPending":
    "Το Weaver βρίσκεται ακόμα σε αυτή τη διεύθυνση· η αποθηκευμένη ισχύει από την επόμενη επανεκκίνηση.",
  "next.security.rememberedNetworks": "Δίκτυα απομνημονευμένων συνεδριών",
  "next.security.rememberedNetworksHelp":
    "Τα προγράμματα περιήγησης σε αυτά τα εύρη μπορούν να επιλέξουν «Απομνημόνευση αυτού του προγράμματος περιήγησης» κατά τη σύνδεση. Ένα CIDR ανά γραμμή· αφήστε το κενό για να επιτρέπεται οποιοσδήποτε πελάτης.",
  "next.security.trustedProxies": "Αξιόπιστα proxy",
  "next.security.trustedProxiesHelp":
    "Οι κεφαλίδες προώθησης γίνονται δεκτές μόνο από αυτές τις διευθύνσεις ή τα CIDR. Αναφέρετε μόνο proxy που εκτελεί η δική σας ανάπτυξη.",
  "next.security.thisBrowser": "Αυτό το πρόγραμμα περιήγησης",
  "next.security.connectionHelp":
    "Η διεύθυνση του άλλου άκρου της σύνδεσης και η διεύθυνση πελάτη που εξήγαγε από αυτήν το Weaver.",
  "next.security.headersIgnored": "Οι κεφαλίδες προώθησης αγνοήθηκαν.",
  "next.security.unknown": "άγνωστο",
  "next.security.draft": "Πρόχειρο",
  "next.security.draftHelp":
    "Πώς ερμηνεύονται οι μη αποθηκευμένες αλλαγές, όπως τις ελέγχει το Weaver καθώς πληκτρολογείτε.",
  "next.security.draftResolves":
    "Απομνημονευμένες συνεδρίες από {{networks}}· αξιόπιστα proxy: {{proxies}}.",
  "next.security.anyClient": "οποιοσδήποτε πελάτης",
  "next.security.draftRestart":
    "Η διεύθυνση ακρόασης ισχύει από την επόμενη επανεκκίνηση.",
  "next.security.draftLocksOut":
    "Αυτό το πρόγραμμα περιήγησης δεν θα επιτρέπεται πλέον να έχει απομνημονευμένη συνεδρία.",
  "next.security.policyInvalid":
    "Τα αποθηκευμένα δίκτυα απομνημονευμένων συνεδριών δεν είναι έγκυρα, οπότε το Weaver απορρίπτει κάθε απομνημονευμένη συνεδρία. Διορθώστε τα παρακάτω.",
  "next.security.networkSaved":
    "Η πρόσβαση δικτύου αποθηκεύτηκε. Μια αλλαγή της διεύθυνσης ακρόασης ισχύει από την επόμενη επανεκκίνηση.",
  "next.security.lockoutTitle":
    "Αυτό το πρόγραμμα περιήγησης δεν μπορεί πλέον να απομνημονευτεί",
  "next.security.lockoutBody":
    "Αυτό το πρόγραμμα περιήγησης βρίσκεται εκτός των δικτύων που αποθηκεύετε. Αν συνδέθηκε με «Απομνημόνευση αυτού του προγράμματος περιήγησης», θα πρέπει να συνδεθεί ξανά.",
  "next.security.lockoutConfirm": "Αποθήκευση παρ' όλα αυτά",
  "next.backup.requestFailed": "Το αίτημα απέτυχε με κατάσταση {{status}}",
  "next.backup.building": "Δημιουργία της αρχειοθήκης…",
  "next.backup.savedFile": "Αποθηκεύτηκε: {{name}}",
  "next.backup.reading": "Ανάγνωση της αρχειοθήκης…",
  "next.backup.readNeedsRemaps":
    "Η αρχειοθήκη διαβάστηκε. Ορίστε για τις παρακάτω κατηγορίες έναν προορισμό σε αυτό το μηχάνημα.",
  "next.backup.readDone": "Η αρχειοθήκη διαβάστηκε.",
  "next.backup.staging": "Προετοιμασία της επαναφοράς…",
  "next.backup.staged.one":
    "Η επαναφορά προετοιμάστηκε · {{count}} λήψη στο ιστορικό · επανεκκινήστε το Weaver για να εφαρμοστεί",
  "next.backup.staged.other":
    "Η επαναφορά προετοιμάστηκε · {{count}} λήψεις στο ιστορικό · επανεκκινήστε το Weaver για να εφαρμοστεί",
  "next.backup.restored.one": "Επαναφέρθηκε {{count}} λήψη από το ιστορικό",
  "next.backup.restored.other":
    "Επαναφέρθηκαν {{count}} λήψεις από το ιστορικό",
  "next.backup.theDataDirectory": "ο κατάλογος δεδομένων",
  "next.backup.archive": "Αρχειοθήκη",
  "next.backup.archiveHelp":
    "Το αρχείο .enc που δημιούργησε ένα αντίγραφο ασφαλείας, από αυτό ή άλλο μηχάνημα.",
  "next.backup.noFile": "δεν επιλέχθηκε αρχείο",
  "next.backup.chooseFile": "Επιλογή αρχείου",
  "next.backup.password": "Κωδικός πρόσβασης",
  "next.backup.dataDirHelp":
    "Πού γράφονται σε αυτό το μηχάνημα η βάση δεδομένων και η κατάσταση που επαναφέρονται.",
  "next.backup.intermediateDir": "Ενδιάμεσος κατάλογος",
  "next.backup.blankUses": "Αν μείνει κενό, χρησιμοποιείται: {{path}}.",
  "next.backup.readTheArchive": "Ανάγνωση της αρχειοθήκης",
  "next.backup.readTheArchiveHelp":
    "Το Weaver ελέγχει την αρχειοθήκη και αναφέρει τι θα έκανε η επαναφορά της, πριν την εκτελέσει.",
  "next.backup.checking": "έλεγχος…",
  "next.backup.restoreAvailable": "επαναφορά διαθέσιμη",
  "next.backup.restoreUnavailable": "επαναφορά μη διαθέσιμη",
  "next.backup.readArchive": "Ανάγνωση αρχειοθήκης",
  "next.backup.restore": "Επαναφορά",
  "next.backup.restoreHelp":
    "Αντικαθιστά τις ρυθμίσεις, τους παρόχους, τις κατηγορίες και το ιστορικό αυτού του μηχανήματος με εκείνα της αρχειοθήκης.",
  "next.backup.restoreFromArchive": "Επαναφορά από αρχειοθήκη",
  "next.backup.exportNote":
    "ρυθμίσεις, πάροχοι, κατηγορίες, χρονοπρογράμματα και ιστορικό",
  "next.backup.passwordHelp":
    "Η αρχειοθήκη κρυπτογραφείται με αυτόν. Το Weaver δεν μπορεί να τον ανακτήσει για εσάς.",
  "next.backup.confirmPassword": "Επιβεβαίωση κωδικού πρόσβασης",
  "next.backup.stagedRestore": "Προετοιμασμένη επαναφορά",
  "next.backup.waitingRestart": "Αναμονή για επανεκκίνηση",
  "next.backup.lastAttemptFailed": "Η τελευταία προσπάθεια απέτυχε",
  "next.backup.restoreNote": "εφαρμόζεται στην επόμενη εκκίνηση της υπηρεσίας",
  "next.backup.holds": "Τι περιέχει αυτή η αρχειοθήκη",
  "next.backup.keyIncompatibleNote": "μη συμβατό κλειδί",
  "next.backup.taken": "Δημιουργήθηκε",
  "next.backup.rows": "Γραμμές",
  "next.backup.tables": "Πίνακες",
  "next.backup.schema": "Σχήμα",
  "next.backup.encrypted": "Κρυπτογραφημένο",
  "next.backup.takenBy": "Δημιουργήθηκε από",
  "next.backup.sourceDatabase": "Βάση δεδομένων προέλευσης",
  "next.backup.sourceDataDir": "Κατάλογος δεδομένων προέλευσης",
  "next.backup.sourceCompleteDir": "Κατάλογος ολοκληρωμένων προέλευσης",
  "next.backup.sourceIntermediateDir": "Ενδιάμεσος κατάλογος προέλευσης",
  "next.backup.keyIncompatible":
    "Το κλειδί κρυπτογράφησης αυτής της αρχειοθήκης δεν μπορεί να μεταφερθεί στο ρυθμισμένο χώρο κλειδιών, οπότε δεν μπορεί να επαναφερθεί εδώ.",
  "next.backup.categoryDestinations": "Προορισμοί κατηγοριών",
  "next.backup.categoryDestinationsNote":
    "αυτοί οι φάκελοι δεν υπάρχουν σε αυτό το μηχάνημα",
  "next.backup.was": "Πριν",
  "next.backup.now": "Τώρα",
  "next.backup.destinationFor": "Προορισμός για {{name}}",
  "next.backup.download": "Λήψη αντιγράφου ασφαλείας",
  "next.backup.stageRestore": "Προετοιμασία επαναφοράς",
  "next.backup.restoreBody":
    "Όλα όσα γνωρίζει το Weaver — πάροχοι, κατηγορίες, χρονοπρογράμματα, ιστορικό — αντικαθίστανται από εκείνα της αρχειοθήκης. Η επαναφορά γράφεται ξεχωριστά και εφαρμόζεται στην επόμενη εκκίνηση της υπηρεσίας.",
  "next.postProcessing.directorySaved":
    "Ο κατάλογος σεναρίων αποθηκεύτηκε · όλες οι εργασίες σεναρίων απενεργοποιήθηκαν",
  "next.postProcessing.required": "Υποχρεωτικό.",
  "next.postProcessing.defaultValue": "Προεπιλογή: {{value}}.",
  "next.postProcessing.execution": "Εκτέλεση",
  "next.postProcessing.strictOn": "η αυστηρή ασφάλεια είναι ενεργή",
  "next.postProcessing.runScripts": "Εκτέλεση σεναρίων",
  "next.postProcessing.runScriptsHelp":
    "Όταν είναι ανενεργό, το Weaver εντοπίζει σενάρια αλλά δεν εκτελεί κανένα.",
  "next.postProcessing.concurrency": "Ταυτόχρονα σενάρια",
  "next.postProcessing.concurrencyHelp":
    "Πόσα σενάρια μπορούν να εκτελούνται ταυτόχρονα, σε όλες τις λήψεις και τα συμβάντα. Τα σενάρια μιας λήψης εκτελούνται πάντα το ένα μετά το άλλο.",
  "next.postProcessing.grace": "Περιθώριο τερματισμού",
  "next.postProcessing.interpreters": "Διερμηνείς",
  "next.scriptRuntime.autoUpdate": "Αυτόματη ενημέρωση",
  "next.scriptRuntime.lineDropped": "Η {{line}} δεν προσφέρεται πλέον",
  "next.scriptRuntime.upgrade": "Αναβάθμιση σε {{version}}",
  "next.scriptRuntime.error.unreachable":
    "Δεν ήταν δυνατή η σύνδεση με τον διακομιστή λήψης.",
  "next.scriptRuntime.error.hostError":
    "Ο διακομιστής λήψης απάντησε με σφάλμα.",
  "next.scriptRuntime.error.tooLarge":
    "Η λήψη είναι μεγαλύτερη από όσο δέχεται το Weaver.",
  "next.scriptRuntime.error.brokenOff": "Η λήψη διακόπηκε.",
  "next.scriptRuntime.error.stalled": "Η λήψη σταμάτησε να προχωρά.",
  "next.scriptRuntime.error.listing":
    "Δεν ήταν δυνατή η ανάγνωση της λίστας εκδόσεων.",
  "next.scriptRuntime.error.noRelease":
    "Δεν υπάρχει έκδοση για αυτό το μηχάνημα.",
  "next.scriptRuntime.error.notOffered": "Αυτή η έκδοση δεν προσφέρεται.",
  "next.scriptRuntime.error.mismatch":
    "Η λήψη δεν ταιριάζει με το δημοσιευμένο αρχείο.",
  "next.scriptRuntime.error.archive":
    "Το αρχείο που λήφθηκε δεν μπορεί να χρησιμοποιηθεί.",
  "next.scriptRuntime.error.disk":
    "Δεν ήταν δυνατή η ανάγνωση ή η εγγραφή στον κατάλογο δεδομένων.",
  "next.refusal.CLIENT_CONFIG_TOO_LARGE": "Το αρχείο ξεπερνά τα 4 MiB.",
  "next.refusal.CLIENT_CONFIG_NOT_RECOGNISED":
    "Δεν είναι αρχείο διαμόρφωσης SABnzbd, NZBGet ή qBittorrent.",
  "next.refusal.CLIENT_CONFIG_WRONG_CLIENT":
    "Το αρχείο διαμόρφωσης ανήκει σε άλλον πελάτη.",
  "next.refusal.CLIENT_CONFIG_INVALID":
    "Δεν είναι δυνατή η ανάγνωση του αρχείου διαμόρφωσης.",
  "next.refusal.CLIENT_CONFIG_PATH_MAP_INVALID":
    "Η αντιστοίχιση διαδρομών δεν είναι έγκυρη.",
  "next.refusal.TORRENT_IMPORT_TOO_LARGE": "Το αρχείο είναι πολύ μεγάλο.",
  "next.refusal.TORRENT_IMPORT_INVALID":
    "Δεν είναι δυνατή η ανάγνωση των αρχείων του torrent.",
  "next.refusal.TORRENT_IMPORT_FAILED":
    "Η εισαγωγή απέτυχε. Δείτε το αρχείο καταγραφής.",
  "next.refusal.TORRENT_IMPORT_BAD_REQUEST":
    "Το αίτημα εισαγωγής δεν είναι έγκυρο.",
  "next.refusal.REAUTH_REQUIRED":
    "Επιβεβαιώστε ξανά τον κωδικό σας για να το κάνετε αυτό.",
  "next.refusal.SCRIPT_RUNTIME_BUSY":
    "Εγκαθίσταται ή αφαιρείται αυτή τη στιγμή.",
  "next.refusal.SCRIPT_RUNTIME_ALREADY_INSTALLED": "Είναι ήδη εγκατεστημένο.",
  "next.refusal.SCRIPT_RUNTIME_NOT_INSTALLED": "Δεν είναι εγκατεστημένο.",
  "next.refusal.SCRIPT_RUNTIME_VERSION_NOT_REPORTED":
    "Αυτή η έκδοση δεν προσφέρεται.",
  "next.refusal.SCRIPT_RUNTIME_LINE_NOT_OFFERED":
    "Αυτή η έκδοση δεν προσφέρεται.",
  "next.refusal.SCRIPT_RUNTIME_DISK_FAILED":
    "Δεν ήταν δυνατή η ανάγνωση ή η εγγραφή στον κατάλογο δεδομένων.",
  "next.postProcessing.interpretersNote":
    "αν μείνει κενό, χρησιμοποιείται ό,τι υπάρχει στο PATH της υπηρεσίας",
  "next.postProcessing.directory": "Κατάλογος σεναρίων",
  "next.postProcessing.directoryNote":
    "διαβάζεται από το σύστημα αρχείων της ίδιας της υπηρεσίας",
  "next.postProcessing.directoryLabel": "Κατάλογος",
  "next.postProcessing.directoryHelp":
    "Τα σενάρια εντοπίζονται εδώ. Το Weaver δεν τα μεταφορτώνει, δεν τα επεξεργάζεται και δεν τα διαγράφει ποτέ.",
  "next.postProcessing.change": "Αλλαγή",
  "next.postProcessing.script": "Σενάριο",
  "next.postProcessing.timeout": "Χρονικό όριο",
  "next.postProcessing.enabled": "Ενεργό",
  "next.postProcessing.missing": "λείπει",
  "next.postProcessing.runMode": "Τρόπος εκτέλεσης",
  "next.postProcessing.blocking": "Με αναμονή",
  "next.postProcessing.fireAndForget": "Χωρίς αναμονή",
  "next.postProcessing.moveUp": "Μετακίνηση πάνω",
  "next.postProcessing.moveDown": "Μετακίνηση κάτω",
  "next.postProcessing.adapter": "Προσαρμογέας",
  "next.postProcessing.discoveredEmpty":
    "Δεν βρέθηκαν σενάρια. Τοποθετήστε ένα στον κατάλογο σεναρίων και ανανεώστε.",
  "next.postProcessing.problems": "Σενάρια που δεν ήταν δυνατό να διαβαστούν",
  "next.postProcessing.changeDirTitle": "Αλλαγή καταλόγου σεναρίων",
  "next.postProcessing.changeDirConfirm": "Αλλαγή καταλόγου",
  "next.postProcessing.changeDirBody":
    "Όλες οι εργασίες σεναρίων απενεργοποιούνται, επειδή ένα όνομα στον νέο κατάλογο μπορεί να μην αντιστοιχεί στο σενάριο που είχε συνδεθεί. Ό,τι έχει αποθηκευτεί σε αυτές διατηρείται. Κανένα αρχείο στον δίσκο δεν αγγίζεται.",
  "next.postProcessing.events": "Σενάρια συμβάντων και διατήρηση εξόδου",
  "next.postProcessing.eventsNote":
    "τα συμβάντα ουράς μιας λήψης εκτελούνται ένα κάθε φορά",
  "next.postProcessing.eventTimeout": "Προεπιλεγμένο χρονικό όριο συμβάντων",
  "next.postProcessing.eventTimeoutHelp":
    "Χρησιμοποιείται όταν μια εργασία σεναρίου για ουρά, σάρωση, χρονοπρόγραμμα ή ροή δεν έχει δικό της χρονικό όριο.",
  "next.postProcessing.fileEventInterval": "Διάστημα συμβάντων αρχείων",
  "next.postProcessing.fileEventIntervalHelp":
    "Ο ελάχιστος χρόνος μεταξύ συμβάντων αρχείων για μία λήψη. Το 0 δεν τα περιορίζει· το -1 τα απενεργοποιεί. Μια λήψη άμεσης αποθήκευσης μπορεί να μην έχει αρχείο αρχειοθήκης για να το εξετάσει ένα σενάριο.",
  "next.postProcessing.outputRuns": "Διατηρούμενες εκτελέσεις ανά λήψη",
  "next.postProcessing.outputRunsHelp":
    "Πόσες από τις νεότερες εκτελέσεις διατηρούνται για κάθε λήψη και για κάθε σάρωση, χρονοπρόγραμμα ή ροή.",
  "next.postProcessing.outputFailedRuns": "Διατήρηση αποτυχημένων εκτελέσεων",
  "next.postProcessing.outputFailedRunsHelp":
    "Αποτυχημένες εκτελέσεις που διατηρούνται πέρα από αυτό το πλήθος για κάθε λήψη, ώστε οι αποτυχίες να μπορούν να εξεταστούν.",
  "next.postProcessing.outputLoweringDeletes":
    "Αν το μειώσετε, οι παλαιότερες εκτελέσεις κάθε λήψης διαγράφονται μόλις αποθηκεύσετε.",
  "next.postProcessing.outputTruncatedChip": "Περικομμένο",
  "next.postProcessing.kindPostProcessing": "Μετεπεξεργασία",
  "next.postProcessing.kindQueue": "Ουρά",
  "next.postProcessing.kindScan": "Σάρωση",
  "next.postProcessing.kindFeed": "Ροή",
  "next.postProcessing.kindRule": "Κανόνας",
  "next.postProcessing.instances": "Εργασίες",
  "next.postProcessing.instancesNote":
    "οι εργασίες για όλες τις κατηγορίες εκτελούνται πριν από τις εργασίες μιας κατηγορίας",
  "next.postProcessing.instancesNoteOnlyWithout":
    "οι εργασίες για όλες τις κατηγορίες εκτελούνται μόνο όταν η κατηγορία δεν έχει δικές της",
  "next.postProcessing.noInstances": "Δεν υπάρχουν εργασίες ακόμα.",
  "next.postProcessing.createInstance": "Προσθήκη εργασίας",
  "next.postProcessing.chooseScript": "Επιλογή σεναρίου",
  "next.postProcessing.queueEvent": "Συμβάν ουράς",
  "next.postProcessing.instanceName": "Όνομα εργασίας",
  "next.postProcessing.instanceNameHelp":
    "Αν μείνει κενό, χρησιμοποιείται το όνομα του σεναρίου.",
  "next.postProcessing.inputs": "Είσοδοι",
  "next.postProcessing.noInputs": "Αυτή η εργασία δεν έχει εισόδους.",
  "next.postProcessing.secret": "Μυστικό",
  "next.postProcessing.secretLinkHelp":
    "Συνδέεται από Ρυθμίσεις · Σενάρια · Μυστικά. Το σενάριο λαμβάνει την τιμή του όταν εκτελείται· δεν εμφανίζεται ποτέ εδώ.",
  "next.postProcessing.chooseSecret": "Επιλογή μυστικού",
  "next.postProcessing.noSecret": "Κανένα μυστικό",
  "next.postProcessing.createSecret": "Δημιουργία νέου μυστικού…",
  "next.postProcessing.inputIsSecret": "Η είσοδος {{name}} είναι μυστικό",
  "next.postProcessing.undeclaredInput":
    "Δεν υπάρχει στην κεφαλίδα του σεναρίου.",
  "next.postProcessing.removeInput": "Αφαίρεση {{name}}",
  "next.postProcessing.newInputName": "Όνομα νέας εισόδου",
  "next.postProcessing.newInputValue": "Τιμή νέας εισόδου",
  "next.postProcessing.newInputIsSecret": "Η νέα είσοδος είναι μυστικό",
  "next.postProcessing.ownSecretSaved":
    "Αποθηκεύτηκε. Πληκτρολογήστε για αντικατάσταση.",
  "next.postProcessing.addInput": "Προσθήκη εισόδου",
  "next.postProcessing.inputNameInvalid":
    "Χρησιμοποιήστε γράμματα, ψηφία, - και _, ξεκινώντας με γράμμα. Τέτοια τμήματα μπορούν να ενώνονται με τελείες.",
  "next.postProcessing.inputNameTaken":
    "Αυτή η εργασία έχει ήδη είσοδο με αυτό το όνομα.",
  "next.postProcessing.runPolicy": "Πώς εκτελείται",
  "next.postProcessing.categories": "Κατηγορίες",
  "next.postProcessing.categoriesHelp":
    "Εκτελείται μόνο για λήψεις σε αυτές τις κατηγορίες. Αν δεν επιλεγεί καμία, εκτελείται για όλες τις κατηγορίες.",
  "next.postProcessing.everyCategory": "Όλες οι κατηγορίες",
  "next.postProcessing.noCategories": "Δεν έχουν οριστεί κατηγορίες",
  "next.postProcessing.runTimes": "Χρόνοι εκτέλεσης",
  "next.postProcessing.runTimeNeeded":
    "Ορίστε μια ώρα εκτέλεσης για αυτή την εργασία ή ενεργοποιήστε την εκτέλεση κατά την εκκίνηση.",
  "next.postProcessing.runTimeInvalid":
    "Το {{time}} δεν είναι ώρα. Χρησιμοποιήστε HH:MM ή *:MM για κάθε ώρα.",
  "next.postProcessing.runModeHelp":
    "Με αναμονή: αναμένεται η ολοκλήρωση πριν συμβεί οτιδήποτε άλλο. Χωρίς αναμονή: ξεκινά και αφήνεται να ολοκληρωθεί μόνο του.",
  "next.postProcessing.timeoutHelp":
    "Το 0 χρησιμοποιεί την προεπιλογή: μία ημέρα για σενάριο μετεπεξεργασίας, το προεπιλεγμένο χρονικό όριο συμβάντων για τα υπόλοιπα. Το μέγιστο είναι 7 ημέρες.",
  "next.postProcessing.timeoutDefault": "Προεπιλογή",
  "next.postProcessing.enabledFor": "Η εργασία {{name}} είναι ενεργή",
  "next.postProcessing.headerDrift":
    "Οι είσοδοι διαφέρουν από την κεφαλίδα του σεναρίου",
  "next.postProcessing.headerDriftBody":
    "Οι είσοδοι αυτής της εργασίας δεν αντιστοιχούν πλέον σε όσα δηλώνει η κεφαλίδα του σεναρίου. Επαναλάβετε την εφαρμογή από την κεφαλίδα για να ευθυγραμμιστούν· οι αποθηκευμένες τιμές διατηρούνται.",
  "next.postProcessing.reapply": "Επανεφαρμογή από την κεφαλίδα",
  "next.postProcessing.reapplyBody":
    "Οι αποθηκευμένες τιμές διατηρούνται, οι νέες είσοδοι προστίθενται με τις προεπιλογές τους και οι είσοδοι που η κεφαλίδα δεν δηλώνει πλέον αφαιρούνται. Το έναυσμα δεν αλλάζει.",
  "next.postProcessing.reapplied":
    "Η εργασία {{name}} εφαρμόστηκε ξανά από την κεφαλίδα του σεναρίου",
  "next.postProcessing.setUpFromHeader": "Ρύθμιση εργασιών από την κεφαλίδα",
  "next.postProcessing.setUpFromHeaderHelp":
    "Δημιουργεί μια εργασία για κάθε έναυσμα που δηλώνει η κεφαλίδα του σεναρίου και δεν έχει ακόμα εργασία.",
  "next.postProcessing.setUpDone.one":
    "Δημιουργήθηκε {{count}} εργασία για το σενάριο {{name}}",
  "next.postProcessing.setUpDone.other":
    "Δημιουργήθηκαν {{count}} εργασίες για το σενάριο {{name}}",
  "next.postProcessing.instanceCreated": "Η εργασία {{name}} δημιουργήθηκε",
  "next.postProcessing.instanceSaved": "Η εργασία {{name}} αποθηκεύτηκε",
  "next.postProcessing.instanceDeleted": "Η εργασία {{name}} διαγράφηκε",
  "next.postProcessing.deleteTitle": "Διαγραφή εργασίας",
  "next.postProcessing.deleteBody":
    "Η εργασία αφαιρείται, μαζί με τη θέση της σε όποια ροή. Το αρχείο του σεναρίου δεν αγγίζεται.",
  "next.postProcessing.feedGroupNote":
    "εκτελείται στις ροές στις οποίες είναι συνδεδεμένο",
  "next.postProcessing.unconfinedChip": "Χωρίς sandbox",
  "next.postProcessing.sandbox": "Sandbox",
  "next.postProcessing.sandboxScripts": "Εκτέλεση σεναρίων σε sandbox",
  "next.postProcessing.requireSandbox": "Απαίτηση sandbox",
  "next.postProcessing.sandboxFolders": "Πρόσθετοι φάκελοι",
  "next.postProcessing.globalScriptsRun": "Εκτέλεση καθολικών σεναρίων",
  "next.postProcessing.globalScriptsRunHelp":
    "Καθολικό σενάριο είναι μια εργασία χωρίς δική της κατηγορία, που εκτελείται πριν από τις εργασίες μιας κατηγορίας. Αυτή η ρύθμιση καθορίζει αν εκτελείται και για λήψη της οποίας η κατηγορία έχει σενάρια.",
  "next.postProcessing.globalAlways": "Για κάθε λήψη",
  "next.postProcessing.globalOnlyWithout":
    "Μόνο όταν η κατηγορία δεν έχει δικά της",
  "next.postProcessing.test": "Δοκιμή",
  "next.postProcessing.testTitle": "Δοκιμή: {{name}}",
  "next.postProcessing.testNote":
    "Η εργασία όπως είναι αποθηκευμένη, εκτελείται μία φορά με εικονικές εισόδους. Τίποτα από όσα ζητά το σενάριο δεν εφαρμόζεται.",
  "next.postProcessing.testStarting": "Έναρξη της δοκιμής…",
  "next.postProcessing.testRunning": "Σε εκτέλεση",
  "next.postProcessing.testGone":
    "Η υπηρεσία δεν έχει πλέον αυτή τη δοκιμαστική εκτέλεση.",
  "next.postProcessing.testInputs": "Εικονικές είσοδοι",
  "next.postProcessing.testInputsNote":
    "δημιουργήθηκαν για αυτή την εκτέλεση · οι είσοδοι της εργασίας παραλείπονται",
  "next.postProcessing.testArguments": "Ορίσματα",
  "next.postProcessing.testLog": "Καταγραφή εκτέλεσης",
  "next.postProcessing.testLogWaiting":
    "Το σενάριο δεν έχει εμφανίσει τίποτα ακόμα.",
  "next.postProcessing.testLogEmpty": "Το σενάριο δεν εμφάνισε τίποτα.",
  "next.postProcessing.testCommands": "Τι ζήτησε το σενάριο",
  "next.postProcessing.testCommandsNote": "τίποτα από αυτά δεν εφαρμόστηκε",
  "next.postProcessing.testCommandsTruncated":
    "Το σενάριο ζήτησε περισσότερα από όσα εμφανίζονται εδώ.",
  "next.postProcessing.testAgain": "Νέα εκτέλεση",
  "next.postProcessing.cancelTest": "Ακύρωση δοκιμής",
  "next.scriptRuns.note": "νεότερες πρώτα",
  "next.scriptRuns.finished": "Ολοκληρώθηκε",
  "next.scriptRuns.trigger": "Έναυσμα",
  "next.scriptRuns.instance": "Εργασία σεναρίου",
  "next.scriptRuns.exitCode": "Κωδικός εξόδου",
  "next.scriptRuns.duration": "Διάρκεια",
  "next.scriptRuns.filter": "Φιλτράρισμα κατά έναυσμα",
  "next.scriptRuns.allTriggers": "Όλα τα εναύσματα",
  "next.scriptRuns.copyOutput": "Αντιγραφή εξόδου",
  "next.scriptRuns.copied": "Η έξοδος αντιγράφηκε στο πρόχειρο",
  "next.scriptRuns.copyBlocked":
    "Το πρόγραμμα περιήγησης απέκλεισε το πρόχειρο.",
  "next.scriptRuns.loadingOutput": "Ανάγνωση της εξόδου…",
  "next.scriptRuns.outputOf": "Έξοδος: {{name}}",
  "next.scriptRuns.status.all": "Όλες",
  "next.scriptRuns.status.succeeded": "Επιτυχία",
  "next.scriptRuns.status.warning": "Προειδοποίηση",
  "next.scriptRuns.status.failed": "Αποτυχία",
  "next.scriptRuns.status.timedOut": "Λήξη χρονικού ορίου",
  "next.scriptRuns.status.interrupted": "Διακόπηκε",
  "next.scriptRuns.status.skipped": "Παραλείφθηκε",
  "next.scriptRuns.status.cancelled": "Ακυρώθηκε",
  "next.scriptRuns.noneMatch":
    "Καμία εκτέλεση δεν ταιριάζει σε αυτά τα φίλτρα.",
  "next.providers.oneBlock": "Εφάπαξ πακέτο",
  "next.providers.plain": "Χωρίς κρυπτογράφηση",
  "next.providers.backfillServer": "Διακομιστής συμπλήρωσης",
  "next.providers.primary": "Κύριος",
  "next.providers.secondary": "Δευτερεύων",
  "next.providers.priorityN": "Προτεραιότητα {{priority}}",
  "next.providers.hostRequired":
    "Ένας πάροχος χρειάζεται όνομα κεντρικού υπολογιστή.",
  "next.providers.servers": "Διακομιστές",
  "next.providers.host": "Κεντρικός υπολογιστής",
  "next.providers.connections": "Συνδέσεις",
  "next.providers.transport": "Μεταφορά",
  "next.providers.role": "Ρόλος",
  "next.providers.empty":
    "Δεν υπάρχουν πάροχοι ακόμα. Προσθέστε έναν για να ξεκινήσουν οι λήψεις.",
  "next.providers.add": "Προσθήκη παρόχου",
  "next.providers.enabledAria": "Ο πάροχος {{host}} είναι ενεργός",
  "next.providers.connection": "Σύνδεση",
  "next.providers.port": "Θύρα",
  "next.providers.username": "Όνομα χρήστη",
  "next.providers.password": "Κωδικός πρόσβασης",
  "next.providers.passwordKeep":
    "Αφήστε το κενό για να διατηρηθεί ο αποθηκευμένος κωδικός.",
  "next.providers.enabled": "Ενεργός",
  "next.providers.killSwitchHelp":
    "Αποθήκευση αυτού του παρόχου απενεργοποιημένου, χωρίς δοκιμή και χωρίς να επιτρέπεται καμία έξοδος. Ορίστε τη διαδρομή του στη Δικτύωση και μετά ενεργοποιήστε τον εδώ.",
  "next.providers.priority": "Προτεραιότητα",
  "next.providers.priorityHelp":
    "Οι μικρότεροι αριθμοί έχουν προτεραιότητα. Πάροχοι με τον ίδιο αριθμό μοιράζονται το εύρος ζώνης. Οι μεγαλύτεροι αριθμοί χρησιμοποιούνται μόνο όταν οι προηγούμενες ομάδες δεν μπορούν να παράσχουν το άρθρο· οι απασχολημένες συνδέσεις δεν προκαλούν μετάβαση σε εναλλακτικό.",
  "next.providers.backfillServerHelp":
    "Συμπληρώνει μόνο άρθρα που δεν έχουν οι κύριοι διακομιστές. Δεν χρησιμοποιείται ποτέ όταν ένας κύριος διακομιστής είναι εκτός λειτουργίας ή απορρίπτει τα διαπιστευτήριά του.",
  "next.providers.retention": "Διατήρηση",
  "next.providers.days": "ημέρες",
  "next.providers.unlimitedSpeed": "Απεριόριστη ταχύτητα",
  "next.providers.speedCeiling": "Ανώτατη ταχύτητα",
  "next.providers.quota": "Ποσόστωση δεδομένων",
  "next.providers.networkRoute": "Διαδρομή δικτύου",
  "next.providers.provider": "Πάροχος",
  "next.providers.priorityNote": "προτεραιότητα {{priority}}",
  "next.providers.remove": "Αφαίρεση παρόχου",
  "next.providers.resetUsage": "Μηδενισμός χρήσης",
  "next.providers.testing": "Δοκιμή…",
  "next.providers.saving": "Δοκιμή και αποθήκευση…",
  "next.providers.test": "Δοκιμή σύνδεσης",
  "next.providers.loading": "Φόρτωση παρόχου…",
  "next.providers.pipelining": "pipelining",
  "next.providers.certMismatch":
    "Το πιστοποιητικό αυτού του διακομιστή αναφέρει διαφορετικό κεντρικό υπολογιστή. Εμπιστευτείτε το μόνο αν είστε βέβαιοι ότι είναι ο διακομιστής του παρόχου σας.",
  "next.providers.trustCert": "Εμπιστοσύνη σε αυτό το πιστοποιητικό",
  "next.providers.removeBody":
    "Το Weaver θα σταματήσει να χρησιμοποιεί τον πάροχο {{host}}. Οι λήψεις σε εξέλιξη περνούν στους υπόλοιπους παρόχους.",
  "next.providers.thisProvider": "αυτόν",
  "next.providers.quotaWindow": "Περίοδος ποσόστωσης",
  "next.providers.usedSoFar": "Χρήση μέχρι τώρα: {{size}}.",
  "next.rss.accept": "Αποδοχή",
  "next.rss.reject": "Απόρριψη",
  "next.rss.match": "Αντιστοίχιση",
  "next.rss.sizeHelp": "Σε byte. Κενό σημαίνει χωρίς όριο.",
  "next.rss.sizeHelpValue": "Σε byte — {{size}}.",
  "next.rss.everyHours.one": "Κάθε ώρα.",
  "next.rss.everyHours.other": "Κάθε {{count}} ώρες.",
  "next.rss.everyMinutes.one": "Κάθε λεπτό.",
  "next.rss.everyMinutes.other": "Κάθε {{count}} λεπτά.",
  "next.rss.everySeconds.one": "Κάθε δευτερόλεπτο.",
  "next.rss.everySeconds.other": "Κάθε {{count}} δευτερόλεπτα.",
  "next.rss.decision.submitted": "υποβλήθηκε",
  "next.rss.decision.accepted": "έγινε δεκτό",
  "next.rss.decision.rejected": "απορρίφθηκε",
  "next.rss.decision.ignored": "αγνοήθηκε",
  "next.rss.decision.error": "σφάλμα",
  "next.rss.decision.waiting": "αναμονή για torrent",
  "next.rss.paused": "σε παύση",
  "next.rss.notPolled": "δεν έχει ελεγχθεί ακόμα",
  "next.rss.feedsPolled.one": "Ελέγχθηκε {{count}} ροή",
  "next.rss.feedsPolled.other": "Ελέγχθηκαν {{count}} ροές",
  "next.rss.itemsNew.one": "{{count}} νέο",
  "next.rss.itemsNew.other": "{{count}} νέα",
  "next.rss.itemsQueued.one": "{{count}} σε ουρά",
  "next.rss.itemsQueued.other": "{{count}} σε ουρά",
  "next.rss.itemsIgnored.one": "{{count}} αγνοήθηκε",
  "next.rss.itemsIgnored.other": "{{count}} αγνοήθηκαν",
  "next.rss.noCategory": "Καμία",
  "next.rss.nameRequired": "Μια ροή χρειάζεται όνομα.",
  "next.rss.urlRequired": "Μια ροή χρειάζεται URL.",
  "next.rss.feedRequired": "Επιλέξτε τη ροή στην οποία ανήκει αυτός ο κανόνας.",
  "next.rss.polling": "Έλεγχος ροής {{name}}…",
  "next.rss.pollingAll": "Έλεγχος όλων των ροών…",
  "next.rss.syncFinished": "Ο συγχρονισμός ολοκληρώθηκε.",
  "next.rss.feeds": "Ροές",
  "next.rss.name": "Όνομα",
  "next.rss.url": "URL",
  "next.rss.interval": "Διάστημα",
  "next.rss.lastPoll": "Τελευταίος έλεγχος",
  "next.rss.feedsEmpty":
    "Δεν υπάρχουν ροές. Προσθέστε μία για να παρακολουθεί το Weaver την αναζήτηση ενός indexer.",
  "next.rss.addFeed": "Προσθήκη ροής",
  "next.rss.poll": "Έλεγχος",
  "next.rss.rules": "Κανόνες ροής",
  "next.rss.rulesNote": "εφαρμόζονται με τη σειρά, ισχύει η πρώτη αντιστοιχία",
  "next.rss.feed": "Ροή",
  "next.rss.action": "Ενέργεια",
  "next.rss.order": "Σειρά",
  "next.rss.titleMatches": "Ο τίτλος ταιριάζει με",
  "next.rss.filesInto": "Καταχώριση σε",
  "next.rss.rulesEmpty":
    "Δεν υπάρχουν κανόνες. Κάθε στοιχείο που αναφέρει μια ροή γίνεται δεκτό.",
  "next.rss.addRule": "Προσθήκη κανόνα",
  "next.rss.anything": "οτιδήποτε",
  "next.rss.recentlySeen": "Πρόσφατα",
  "next.rss.remembered.one": "{{count}} απομνημονευμένο",
  "next.rss.remembered.other": "{{count}} απομνημονευμένα",
  "next.rss.item": "Στοιχείο",
  "next.rss.decisionColumn": "Απόφαση",
  "next.rss.size": "Μέγεθος",
  "next.rss.seen": "Εμφανίστηκε",
  "next.rss.seenEmpty":
    "Δεν έχει εμφανιστεί τίποτα ακόμα. Τα στοιχεία εμφανίζονται εδώ μόλις ελεγχθεί μια ροή.",
  "next.rss.clearHistory": "Εκκαθάριση ιστορικού",
  "next.rss.urlHelp":
    "Η αναζήτηση RSS ή Newznab του indexer, με το κλειδί API του.",
  "next.rss.enabled": "Ενεργή",
  "next.rss.killSwitchHelp":
    "Αποθήκευση αυτής της ροής απενεργοποιημένης, χωρίς να επιτρέπεται καμία έξοδος. Ορίστε τη διαδρομή της στη Δικτύωση και μετά ενεργοποιήστε την εδώ.",
  "next.rss.pollInterval": "Διάστημα ελέγχου",
  "next.rss.defaultCategory": "Προεπιλεγμένη κατηγορία",
  "next.rss.defaultCategoryHelp":
    "Σε ποια κατηγορία καταχωρίζεται ένα στοιχείο που έγινε δεκτό, όταν κανένας κανόνας δεν την παρακάμπτει.",
  "next.rss.feedScripts": "Σενάρια ροής",
  "next.rss.feedScriptsHelp":
    "Οι εργασίες ροής που εκτελεί αυτή η ροή, με αυτή τη σειρά. Αν δεν υπάρχει καμία, δεν εκτελείται κανένα σενάριο.",
  "next.rss.attachScript": "Σύνδεση εργασίας ροής",
  "next.rss.noFeedInstances":
    "Δεν υπάρχουν εργασίες ροής ακόμα. Δημιουργήστε μία στα Σενάρια.",
  "next.rss.defaultMetadata": "Προεπιλεγμένα μεταδεδομένα",
  "next.rss.defaultMetadataHelp":
    "Ένα κλειδί = τιμή ανά γραμμή, που επισυνάπτεται σε κάθε στοιχείο που βάζει στην ουρά αυτή η ροή.",
  "next.rss.credentials": "Διαπιστευτήρια",
  "next.rss.credentialsNote": "προαιρετικά · αποθηκεύονται μόνο για εγγραφή",
  "next.rss.username": "Όνομα χρήστη",
  "next.rss.password": "Κωδικός πρόσβασης",
  "next.rss.passwordStored": "Αποθηκευμένος. Αφήστε το κενό για να διατηρηθεί.",
  "next.rss.forgetPassword": "Διαγραφή του αποθηκευμένου κωδικού",
  "next.rss.orderHelp": "Οι μικρότεροι αριθμοί δοκιμάζονται πρώτοι.",
  "next.rss.titleMatchesHelp":
    "Κανονική έκφραση. Κενό ταιριάζει με κάθε τίτλο.",
  "next.rss.feedCategories": "Κατηγορίες ροής",
  "next.rss.feedCategoriesHelp":
    "Κατηγορίες χωρισμένες με κόμμα, όπως τις ονομάζει ο indexer. Κενό ταιριάζει με οποιαδήποτε.",
  "next.rss.minSize": "Ελάχιστο μέγεθος",
  "next.rss.maxSize": "Μέγιστο μέγεθος",
  "next.rss.fileInto": "Καταχώριση σε",
  "next.rss.fileIntoHelp":
    "Παρακάμπτει την προεπιλεγμένη κατηγορία της ροής για στοιχεία που δέχεται αυτός ο κανόνας.",
  "next.rss.metadata": "Μεταδεδομένα",
  "next.rss.metadataHelp":
    "Ένα κλειδί = τιμή ανά γραμμή, που επισυνάπτεται στα στοιχεία που δέχεται αυτός ο κανόνας.",
  "next.rss.pollAll": "Έλεγχος όλων",
  "next.rss.newFeed": "νέα ροή",
  "next.rss.removeFeed": "Αφαίρεση ροής",
  "next.rss.editRule": "Επεξεργασία κανόνα",
  "next.rss.rule": "Κανόνας",
  "next.rss.removeRule": "Αφαίρεση κανόνα",
  "next.rss.removeFeedBody":
    "Μαζί της αφαιρούνται οι κανόνες της και ό,τι θυμάται ότι έχει δει. Οι λήψεις που έχει ήδη βάλει στην ουρά δεν επηρεάζονται.",
  "next.rss.removeRuleBody":
    "Τα στοιχεία για τα οποία αποφάσιζε αυτός ο κανόνας περνούν στους επόμενους κανόνες.",
  "next.rss.clearSeenTitle": "Εκκαθάριση ιστορικού εμφανίσεων",
  "next.rss.forgetItemTitle": "Διαγραφή αυτού του στοιχείου",
  "next.rss.items.one": "{{count}} στοιχείο",
  "next.rss.items.other": "{{count}} στοιχεία",
  "next.rss.forgetItem": "Διαγραφή στοιχείου",
  "next.rss.clearSeenBody":
    "Κάθε ροή μπορεί να βάλει ξανά στην ουρά οτιδήποτε αναφέρει στον επόμενο έλεγχό της.",
  "next.rss.forgetItemBody":
    "Ο επόμενος έλεγχος που αναφέρει αυτό το στοιχείο θα το θεωρήσει νέο και μπορεί να το βάλει ξανά στην ουρά.",
  "next.proxies.clearStored": "Εκκαθάριση",
  "next.proxies.keepStored": "Διατήρηση",
  "next.proxies.clearedPlaceholder": "Αφαιρείται κατά την αποθήκευση",
  "next.proxies.storedCleared":
    "Η αποθηκευμένη τιμή αφαιρείται όταν αποθηκεύσετε. Πληκτρολογήστε νέα για να την αντικαταστήσετε.",
  "next.proxies.typeLocked":
    "Ένα προφίλ διατηρεί τον τύπο του. Προσθέστε νέο προφίλ για να χρησιμοποιήσετε άλλον.",
  "next.inspector.removeFailed": "Δεν ήταν δυνατή η αφαίρεση αυτής της λήψης.",
  "next.schedules.pauseWatchFolder": "Παύση σάρωσης φακέλου παρακολούθησης",
  "next.schedules.resumeWatchFolder": "Συνέχιση σάρωσης φακέλου παρακολούθησης",
  "next.schedules.pauseRss": "Παύση RSS",
  "next.schedules.resumeRss": "Συνέχιση RSS",
  "next.schedules.pauseTorrents": "Παύση torrent",
  "next.schedules.resumeTorrents": "Συνέχιση torrent",
  "next.schedules.trackRss": "RSS",
  "next.schedules.trackTorrents": "Torrent",
  "next.schedules.speedGlobal": "Καθολικό",
  "next.schedules.speedGlobalField": "Καθολικό όριο",
  "next.schedules.speedEgresses": "Έξοδοι",
  "next.schedules.speedServers": "Πάροχοι",
  "next.schedules.speedUnit": "MB/s",
  "next.schedules.speedLeaveAsIs": "ως έχει",
  "next.schedules.speedInvalid":
    "Ένα όριο ταχύτητας είναι αριθμός MB/s, 0 ή μεγαλύτερος.",
  "next.schedules.speedNeeded": "Ορίστε τουλάχιστον ένα όριο.",
  "next.schedules.speedNothing": "Δεν ορίζει τίποτα",
  "next.schedules.unlimited": "απεριόριστο",
  "next.schedules.egress": "Έξοδος",
  "next.schedules.quotaCounting": "Λήψεις",
  "next.schedules.quotaCountOn": "Καταμέτρηση λήψεων στην ποσόστωση",
  "next.schedules.quotaCountOff": "Διακοπή καταμέτρησης λήψεων στην ποσόστωση",
  "next.schedules.everyEgress": "Όλες οι έξοδοι",
  "next.schedules.setProfile": "Αλλαγή προφίλ υλικού",
  "next.schedules.profileTo": "Αλλαγή σε {{profile}}",
  "next.schedules.setSplit": "Κατανομή εύρους ζώνης",
  "next.schedules.splitLift": "Άρση",
  "next.schedules.splitTo":
    "Κατανομή εύρους ζώνης: Usenet {{usenet}}%, torrent {{torrent}}%",
  "next.schedules.splitLifted": "Κατανομή εύρους ζώνης: άρση",
  "next.schedules.profile": "Προφίλ υλικού",
  "next.schedules.profileHelp":
    "Ισχύει μέχρι τον επόμενο κανόνα προφίλ. Προσφέρονται μόνο τα προφίλ που μπορεί να υποστηρίξει αυτό το μηχάνημα.",
  "next.system.kernels": "Υπολογιστικοί πυρήνες",
  "next.system.kernelsNote":
    "ταχύτεροι πρώτα · επισημαίνεται αυτός που χρησιμοποιείται",
  "next.system.kernelLadder":
    "Υπολογιστικοί πυρήνες που μπορεί να επιλέξει αυτή η βιβλιοθήκη, ταχύτεροι πρώτα",
  "next.system.kernelPinned": "καθορίζεται από τη μεταβλητή {{variable}}",
  "next.system.kernel.yencDecode": "Αποκωδικοποίηση yEnc",
  "next.system.kernel.yencCrc32": "CRC32 άρθρων",
  "next.system.kernel.par2Repair": "Επιδιόρθωση PAR2",
  "next.system.kernel.par2Md5": "PAR2 MD5",
  "next.system.kernel.par2Crc32": "PAR2 CRC32",
  "next.system.kernel.rarRecovery": "Εγγραφές ανάκτησης RAR5",
  "next.system.kernel.rarCrc32": "RAR CRC32",
  "next.system.kernel.rarSha1": "RAR SHA-1",
  "next.system.kernel.rarAes": "Αποκρυπτογράφηση RAR",
  "next.login.username": "Όνομα χρήστη",
  "next.login.password": "Κωδικός πρόσβασης",
  "next.login.submit": "Σύνδεση",
  "next.login.signingIn": "Σύνδεση…",
  "next.login.invalid":
    "Μη έγκυρα διαπιστευτήρια. Ελέγξτε το όνομα χρήστη και τον κωδικό πρόσβασης.",
  "next.login.tooMany":
    "Πάρα πολλές προσπάθειες σύνδεσης. Περιμένετε ένα λεπτό και δοκιμάστε ξανά.",
  "next.login.failed": "Η σύνδεση απέτυχε: {{error}}",
  "next.login.unreachable":
    "Το Weaver δεν αποκρίνεται. Ελέγξτε ότι εκτελείται και δοκιμάστε ξανά.",
  "next.login.forgot": "Ξεχάσατε τον κωδικό σας;",
  "next.login.resetHelp":
    "Σταματήστε το Weaver και ξεκινήστε το ξανά με επαναφορά σύνδεσης και νέα αρχικά διαπιστευτήρια. Ένα αρχείο κωδικού είναι ασφαλέστερο από έναν κωδικό στο περιβάλλον.",
  "next.login.docker": "Docker",
  "next.login.bareMetal": "Απευθείας εγκατάσταση",
  "next.job.deleteSaveFiles": "Διαγραφή, διατήρηση αρχείων",
  "next.job.deleteAllTitle": "Διαγραφή με όλα τα αρχεία",
  "next.job.deleteAllBody":
    "Η εγγραφή αφαιρείται από το ιστορικό και τα ληφθέντα αρχεία της διαγράφονται από τον δίσκο. Αυτό εκτελείται στο παρασκήνιο και δεν αναιρείται.",
  // First-run setup
  "next.firstRun.title": "Καλώς ήρθατε στο Weaver",
  "next.firstRun.step": "Βήμα {{step}} από {{total}}",
  "next.firstRun.stepProvider": "Πάροχος",
  "next.firstRun.stepFolders": "Φάκελοι",
  "next.firstRun.stepPerformance": "Απόδοση",
  "next.firstRun.stepDone": "Τέλος",
  "next.firstRun.skipSetup": "Παράλειψη ρύθμισης",
  "next.firstRun.skip": "Παράλειψη",
  "next.firstRun.back": "Πίσω",
  "next.firstRun.continue": "Συνέχεια",
  "next.firstRun.saving": "Αποθήκευση…",
  "next.firstRun.provider.title": "Συνδέστε τον πάροχο Usenet σας",
  "next.firstRun.provider.tls": "Κρυπτογραφημένη σύνδεση (TLS)",
  "next.providers.certFingerprint": "Αποτύπωμα SHA-256: {{fingerprint}}",
  "next.providers.certIssuedFor":
    "Το πιστοποιητικό αυτού του διακομιστή δεν καλύπτει το όνομα {{host}}. Έχει εκδοθεί για {{names}}. Εμπιστευτείτε το μόνο αν είστε βέβαιοι ότι είναι ο διακομιστής του παρόχου σας.",
  "next.providers.certNames": "Έχει εκδοθεί για {{names}}",
  "next.providers.certificateTrusted":
    "Το πιστοποιητικό θεωρείται αξιόπιστο για αυτόν τον πάροχο.",
  "next.providers.trustTitle": "Εμπιστοσύνη σε αυτό το πιστοποιητικό;",
  "next.providers.trustBody":
    "Το Weaver εξακολουθεί να ελέγχει όλα τα υπόλοιπα στοιχεία του πιστοποιητικού. Δέχεται αυτό ακριβώς το πιστοποιητικό μόνο όταν δεν ταιριάζει το όνομα κεντρικού υπολογιστή και απορρίπτει κάθε άλλο πιστοποιητικό που αναφέρει διαφορετικό κεντρικό υπολογιστή.",
  "next.providers.trustConfirm": "Εμπιστοσύνη στο πιστοποιητικό",
  "next.providers.forgetCertificate": "Διαγραφή πιστοποιητικού",
  "next.firstRun.provider.save": "Αποθήκευση παρόχου",
  "next.firstRun.provider.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση του παρόχου: {{message}}",
  "next.firstRun.provider.saved": "Οι πάροχοί σας",
  "next.firstRun.provider.addAnother": "Προσθήκη άλλου παρόχου",
  "next.firstRun.provider.skip": "Παράλειψη προς το παρόν",
  "next.firstRun.folders.title": "Ρύθμιση φακέλων",
  "next.firstRun.folders.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση των φακέλων: {{message}}",
  "next.firstRun.categories.title": "Κατηγορίες",
  "next.firstRun.categories.body":
    "Μια κατηγορία δίνει στις λήψεις της δικό τους φάκελο. Οι εφαρμογές που στέλνουν λήψεις στο Weaver συνήθως ορίζουν μία, όπως tv ή movies.",
  "next.firstRun.categories.remove": "Αφαίρεση {{name}}",
  "next.firstRun.categories.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση της κατηγορίας: {{message}}",
  "next.firstRun.import.title": "Εισαγωγή",
  "next.firstRun.import.limits": "Όρια ταχύτητας",
  "next.firstRun.import.torrentSettings": "Ρυθμίσεις torrent",
  "next.firstRun.import.alreadyAdded": "Έχει ήδη προστεθεί",
  "next.firstRun.import.added": "Προστέθηκε",
  "next.firstRun.import.notAFolder": "Δεν είναι φάκελος",
  "next.firstRun.import.scriptNotValid": "Μη έγκυρο",
  "next.firstRun.import.scriptAmbiguous": "Πολλά σενάρια",
  "next.firstRun.import.pathMapFrom":
    "Εισαγάγετε τον φάκελο του πελάτη ως πλήρη διαδρομή χωρίς «..».",
  "next.firstRun.import.alreadySet": "Έχει ήδη οριστεί",
  "next.firstRun.import.addScripts": "Προσθήκη εισαγόμενων σεναρίων",
  "next.firstRun.import.skip.queueOrHistory": "Ουρά και ιστορικό",
  "next.firstRun.import.skip.ownInterface": "Διεπαφή ιστού και API",
  "next.firstRun.import.skip.notification": "Ειδοποιήσεις",
  "next.firstRun.import.skip.noPlanField": "Καμία αντίστοιχη ρύθμιση",
  "next.firstRun.import.skip.noMatchingTrigger":
    "Κανένα αντίστοιχο έναυσμα σεναρίου",
  "next.firstRun.import.skip.incomplete": "Ελλιπείς καταχωρίσεις",
  "next.firstRun.import.skip.ignoredByClient":
    "Δεν χρησιμοποιείται από τον πελάτη",
  "next.firstRun.import.skip.notASetting": "Δεν είναι ρύθμιση",
  "next.firstRun.import.skip.unknownKey": "Άγνωστες ρυθμίσεις",
  "next.firstRun.import.skip.unsupportedValue": "Μη υποστηριζόμενες τιμές",
  "next.firstRun.import.setting.listenPort": "Θύρα ακρόασης",
  "next.firstRun.import.setting.ratioLimit": "Όριο αναλογίας",
  "next.firstRun.import.setting.seedingLimit": "Όριο χρόνου seeding (λεπτά)",
  "next.firstRun.import.setting.inactiveSeedingLimit":
    "Όριο χρόνου αδρανούς seeding (λεπτά)",
  "next.firstRun.import.setting.limitAction": "Ενέργεια στο όριο",
  "next.firstRun.import.setting.limitMatch": "Όρια προς επίτευξη",
  "next.firstRun.import.skip.externalCommand": "Εξωτερικές εντολές",
  "next.firstRun.import.skip.noWeaverSetting": "Καμία ρύθμιση στο Weaver",
  "next.firstRun.import.refused.SERVER_NOT_VALID":
    "Το Weaver δεν μπορεί να χρησιμοποιήσει τις ρυθμίσεις αυτού του διακομιστή.",
  "next.firstRun.import.refused.FOLDER_MISSING":
    "Ο φάκελος δεν βρίσκεται σε αυτόν τον διακομιστή.",
  "next.firstRun.import.refused.NOT_A_FOLDER": "Η διαδρομή δεν είναι φάκελος.",
  "next.firstRun.import.refused.FOLDER_UNREADABLE":
    "Δεν είναι δυνατή η ανάγνωση του φακέλου.",
  "next.firstRun.import.refused.ONE_SCRIPTS_FOLDER":
    "Το Weaver χρησιμοποιεί έναν φάκελο σεναρίων και έχει αποθηκευτεί άλλος.",
  "next.firstRun.import.refused.FOLDER_ALREADY_SET":
    "Στο Weaver έχει οριστεί άλλος φάκελος και διατηρήθηκε.",
  "next.firstRun.import.refused.CATEGORY_NAME_INVALID":
    "Το Weaver δεν μπορεί να χρησιμοποιήσει αυτό το όνομα κατηγορίας.",
  "next.firstRun.import.refused.SCRIPT_MISSING":
    "Το σενάριο δεν βρίσκεται στον φάκελο σεναρίων.",
  "next.firstRun.import.refused.SCRIPT_AMBIGUOUS":
    "{{candidates}} σενάρια στον φάκελο σεναρίων έχουν αυτό το όνομα.",
  "next.firstRun.import.refused.SCRIPT_NOT_VALID":
    "Το Weaver δεν μπορεί να χρησιμοποιήσει αυτό το σενάριο.",
  "next.firstRun.import.refused.QUEUE_EVENT_NOT_NAMED":
    "Η διαμόρφωση δεν αναφέρει ποιο συμβάν της ουράς εκτελεί το σενάριο.",
  "next.firstRun.import.refused.ONE_TRIGGER_PER_JOB":
    "Μια εργασία σεναρίου έχει ένα έναυσμα και αυτή προστέθηκε με άλλο.",
  "next.firstRun.import.refused.LISTEN_PORT_PINNED":
    "Η θύρα ακρόασης ορίζεται από το περιβάλλον.",
  "next.firstRun.import.invalid.NOT_BASE64": "Το αρχείο δεν έφτασε ακέραιο.",
  "next.firstRun.import.invalid.NOT_UTF8": "Το αρχείο δεν είναι κείμενο UTF-8.",
  "next.firstRun.import.invalid.LINE_TOO_LONG": "Μια γραμμή είναι πολύ μεγάλη.",
  "next.firstRun.import.invalid.NEWER_VERSION":
    "Το αρχείο προέρχεται από νεότερη έκδοση του πελάτη.",
  "next.firstRun.import.invalid.MALFORMED":
    "Το αρχείο δεν είναι έγκυρο αρχείο διαμόρφωσης.",
  "next.firstRun.import.invalid.SECTION_TOO_DEEP":
    "Οι ενότητες έχουν υπερβολικά βαθιά ένθεση.",
  "next.firstRun.import.invalid.NAME_TOO_LONG": "Ένα όνομα είναι πολύ μεγάλο.",
  "next.firstRun.import.invalid.TOO_MANY_KEYS":
    "Το αρχείο έχει πάρα πολλές ρυθμίσεις.",
  "next.firstRun.import.invalid.EXPANSION_TOO_LARGE":
    "Μια τιμή που παραπέμπει σε άλλες γίνεται πολύ μεγάλη.",
  "next.firstRun.import.invalid.CATEGORIES_NOT_JSON":
    "Το αρχείο κατηγοριών δεν είναι έγκυρο JSON.",
  "next.firstRun.import.invalid.TOO_MANY_SERVERS":
    "Το αρχείο έχει πάρα πολλούς διακομιστές.",
  "next.firstRun.import.invalid.TOO_MANY_CATEGORIES":
    "Το αρχείο έχει πάρα πολλές κατηγορίες.",
  "next.firstRun.import.invalid.TOO_MANY_SCRIPTS":
    "Το αρχείο έχει πάρα πολλά σενάρια.",
  "next.firstRun.import.invalid.TOO_MANY_SCRIPT_OPTIONS":
    "Το αρχείο έχει πάρα πολλές επιλογές σεναρίων.",
  "next.firstRun.import.atLine": "Γραμμή {{line}}: {{reason}}",
  "next.torrentImport.title": "Εισαγωγή",
  "next.torrentImport.pathMap": "Αντιστοίχιση διαδρομών",
  "next.torrentImport.usable": "Αξιοποιήσιμο",
  "next.torrentImport.notMapped": "Χωρίς αντιστοίχιση",
  "next.torrentImport.finalNotKnown": "Άγνωστος τελικός φάκελος",
  "next.torrentImport.categoryUnknown": "Δεν υπάρχει στο Weaver",
  "next.torrentImport.noMetadata": "Χωρίς μεταδεδομένα",
  "next.torrentImport.unfinishedNames": "Αρχεία προς μετονομασία: {{count}}",
  "next.torrentImport.goalMet": "Ο στόχος επιτεύχθηκε: {{action}}",
  "next.torrentImport.selected": "Επιλεγμένα",
  "next.torrentImport.selectNone": "Αποεπιλογή όλων",
  "next.torrentImport.progress": "{{done}} από {{total}}",
  "next.torrentImport.none":
    "Δεν υπάρχουν αρχεία .fastresume σε αυτόν τον φάκελο",
  "next.torrentImport.fileUnreadable":
    "Δεν είναι δυνατή η ανάγνωση του αρχείου. Επιλέξτε ξανά τον φάκελο.",
  "next.torrentImport.pathMapFrom":
    "Εισαγάγετε τον φάκελο του qBittorrent ως πλήρη διαδρομή χωρίς «..».",
  "next.torrentImport.pathMapTo":
    "Εισαγάγετε τον φάκελο σε αυτόν τον διακομιστή ως πλήρη διαδρομή χωρίς «..».",
  "next.torrentImport.invalid.NOT_BENCODE":
    "Το αρχείο δεν είναι αρχείο qBittorrent.",
  "next.torrentImport.invalid.NOT_A_DICTIONARY":
    "Το αρχείο δεν περιέχει τα δεδομένα ενός torrent.",
  "next.torrentImport.invalid.TOO_DEEP":
    "Το αρχείο έχει υπερβολικά βαθιά ένθεση.",
  "next.torrentImport.invalid.TOO_MANY":
    "Το αρχείο έχει περισσότερες καταχωρίσεις από όσες διαβάζει το Weaver.",
  "next.torrentImport.invalid.MISSING_KEY": "Από το αρχείο λείπει μια τιμή.",
  "next.torrentImport.invalid.WRONG_TYPE":
    "Το αρχείο έχει μια τιμή λανθασμένου τύπου.",
  "next.torrentImport.invalid.NOT_UTF8":
    "Το αρχείο έχει κείμενο που δεν είναι UTF-8.",
  "next.torrentImport.invalid.INVALID_VALUE":
    "Το αρχείο έχει μια τιμή που δεν είναι έγκυρη.",
  "next.torrentImport.invalid.INFO_HASH_MISMATCH":
    "Τα αρχεία .fastresume και .torrent ανήκουν σε διαφορετικά torrent.",
  "next.torrentImport.refused.STILL_REMOVING":
    "Το Weaver αφαιρεί ακόμη αυτό το torrent.",
  "next.torrentImport.refused.NOT_MAPPED":
    "Καμία αντιστοίχιση διαδρομών δεν καλύπτει τον φάκελό του.",
  "next.torrentImport.refused.FINAL_NOT_MAPPED":
    "Καμία αντιστοίχιση διαδρομών δεν καλύπτει τον τελικό φάκελό του.",
  "next.torrentImport.refused.FOLDER_MISSING":
    "Ο φάκελός του δεν βρίσκεται σε αυτόν τον διακομιστή.",
  "next.torrentImport.refused.NOT_A_FOLDER":
    "Η διαδρομή του δεν είναι φάκελος.",
  "next.torrentImport.refused.UNKNOWN_FILE_PRIORITY":
    "Ένα αρχείο έχει προτεραιότητα που δεν γνωρίζει το Weaver.",
  "next.torrentImport.refused.INVALID_NAME":
    "Ένα αρχείο έχει όνομα που δεν μπορεί να χρησιμοποιήσει το Weaver.",
  "next.torrentImport.refused.NAME_TAKEN":
    "Δεν είναι δυνατή η μετονομασία ενός αρχείου: το όνομα χρησιμοποιείται ήδη.",
  "next.torrentImport.refused.LINKED_PATH":
    "Ένα αρχείο προς μετονομασία βρίσκεται σε συνδεδεμένο φάκελο.",
  "next.torrentImport.refused.SHARED_FILE":
    "Άλλο torrent χρησιμοποιεί ένα αρχείο προς μετονομασία.",
  "next.torrentImport.refused.RENAME_FAILED":
    "Δεν ήταν δυνατή η μετονομασία ενός αρχείου.",
  "next.torrentImport.refused.EXECUTABLE_FILE":
    "Έχει ένα εκτελέσιμο αρχείο, το οποίο απορρίπτουν οι ρυθμίσεις.",
  "next.torrentImport.refused.UNNAMED": "Το torrent δεν έχει όνομα.",
  "next.torrentImport.refused.FILES_LEAVING":
    "Τα αρχεία του αφαιρούνται μαζί με άλλο torrent.",
  "next.torrentImport.refused.TORRENTS_DISABLED":
    "Τα torrent είναι απενεργοποιημένα.",
  "next.torrentImport.refused.INVALID_TORRENT": "Το torrent δεν είναι έγκυρο.",
  "next.torrentImport.refused.STOPPING": "Το Weaver τερματίζεται.",
  "next.torrentImport.refused.FAILED":
    "Η εισαγωγή απέτυχε. Δείτε το αρχείο καταγραφής.",
  "next.torrentImport.access.AUTHENTICATION_REQUIRED": "Συνδεθείτε ξανά.",
  "next.torrentImport.access.INVALID_API_KEY":
    "Το κλειδί API δεν είναι έγκυρο.",
  "next.torrentImport.access.BROWSER_VERIFICATION_REQUIRED":
    "Δεν ήταν δυνατή η επαλήθευση της συνεδρίας του προγράμματος περιήγησης. Φορτώστε ξανά τη σελίδα.",
  "next.torrentImport.access.FORBIDDEN": "Απαιτείται πρόσβαση διαχειριστή.",
  "next.firstRun.import.schedule.serverOn": "Ενεργοποίηση διακομιστή",
  "next.firstRun.import.schedule.serverOff": "Απενεργοποίηση διακομιστή",
  "next.firstRun.import.schedule.everyHour": "Κάθε ώρα στις :{{minute}}",
  "next.firstRun.import.schedule.resumeAll": "Συνέχιση όλων",
  "next.firstRun.import.schedule.scanWatchFolder":
    "Σάρωση φακέλου παρακολούθησης",
  "next.firstRun.import.schedule.removeFailed":
    "Αφαίρεση αποτυχημένων λήψεων και των αρχείων τους",
  "next.firstRun.import.schedule.removeCompleted":
    "Αφαίρεση ολοκληρωμένων λήψεων από το ιστορικό",
  "next.firstRun.import.schedule.fetchFeeds": "Λήψη ροών RSS",
  "next.firstRun.import.schedule.noWeaverAction": "Καμία ενέργεια στο Weaver",
  "next.firstRun.import.schedule.serverNotSaved":
    "Ο διακομιστής δεν προστέθηκε",
  "next.firstRun.import.schedule.scriptNotValid": "Μη έγκυρο σενάριο",
  "next.firstRun.import.schedule.scriptAmbiguous": "Πολλά σενάρια",
  "next.firstRun.import.schedule.scriptMissing": "Το σενάριο λείπει",
  "next.firstRun.import.refused.NO_WEAVER_ACTION":
    "Το Weaver δεν έχει ενέργεια που να το κάνει αυτό.",
  "next.firstRun.import.refused.SERVER_NOT_SAVED":
    "Ο διακομιστής δεν είναι αποθηκευμένος στο Weaver.",
  "next.firstRun.import.invalid.TOO_MANY_SCHEDULES":
    "Το αρχείο έχει πάρα πολλά χρονοπρογράμματα.",
  "next.firstRun.interests.title": "Τι σας ενδιαφέρει;",
  "next.firstRun.network.title": "Proxy, VPN και διαδρομές",
  "next.firstRun.trackers.title": "Ιδιωτικοί tracker",
  "next.firstRun.gate.body": "Ρυθμίστε τα τώρα ή αργότερα στις Ρυθμίσεις.",
  "next.firstRun.gate.now": "Ρύθμιση τώρα",
  "next.firstRun.addAnother": "Προσθήκη άλλου",
  "next.firstRun.torrentImport.title": "Εισαγωγή torrent",
  "next.firstRun.scripts.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση των σεναρίων: {{message}}",
  "next.firstRun.done.title": "Είστε έτοιμοι",
  "next.firstRun.done.body":
    "Προσθέστε ένα NZB για να ξεκινήσει η πρώτη σας λήψη. Όλα εδώ μπορούν να αλλάξουν αργότερα στις Ρυθμίσεις.",
  "next.firstRun.done.providers": "Πάροχοι",
  "next.firstRun.done.noProvider":
    "Κανένας ακόμα. Προσθέστε έναν στις Ρυθμίσεις πριν από τις λήψεις.",
  "next.firstRun.done.categoriesNone": "Καμία",
  "next.firstRun.done.open": "Άνοιγμα του Weaver",
  "next.firstRun.finishFailed":
    "Δεν ήταν δυνατή η ολοκλήρωση της ρύθμισης: {{message}}",
  // Hardware profile
  "next.performance.title": "Απόδοση",
  "next.performance.profile": "Προφίλ υλικού",
  "next.performance.body": "Επιλέξτε το προφίλ απόδοσης.",
  "next.performance.efficient": "Αποδοτικό",
  "next.performance.balanced": "Ισορροπημένο",
  "next.performance.performance": "Υψηλή απόδοση",
  "next.performance.efficientBody": "Ελαφρύ στους πόρους.",
  "next.performance.balancedBody": "Ισορροπία ταχύτητας και πόρων.",
  "next.performance.performanceBody": "Σχεδιασμένο για ταχύτητα.",
  "next.performance.recommendedTag": "Προτείνεται",
  "next.performance.factDecodeMemory": "{{size}} μνήμη αποκωδικοποίησης 7z",
  "next.performance.factThreads":
    "νήματα: {{decode}} αποκωδικοποίηση · {{extract}} αποσυμπίεση",
  "next.performance.factDownloads": "έως {{count}} ταυτόχρονες λήψεις",
  "next.performance.detected":
    "Προτείνεται για αυτό το μηχάνημα: {{memory}} RAM, {{cores}} πυρήνες.",
  "next.performance.timing":
    "Οι αλλαγές ισχύουν για την επόμενη λήψη ή αποσυμπίεση που ξεκινά· η εργασία που εκτελείται ήδη ολοκληρώνεται με τις ρυθμίσεις με τις οποίες ξεκίνησε.",
  "next.performance.notConfirmed":
    "Εκτελείται το προτεινόμενο προφίλ, χωρίς επιβεβαίωση ακόμα.",
  "next.performance.scheduled":
    "Ένα χρονοπρόγραμμα έχει σε ισχύ τώρα το προφίλ {{profile}}· η επιλογή σας ισχύει όποτε δεν ισχύει κανένας κανόνας χρονοπρογράμματος.",
  "next.performance.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση του προφίλ: {{message}}",
  "next.securityNotice.title": "Διαθέσιμο νέο μοντέλο πρόσβασης",
  "next.securityNotice.intro":
    "Αυτή η εγκατάσταση χρησιμοποιεί ακόμα τις ρυθμίσεις πρόσβασης που είχε πριν από την 0.12.0, οπότε δεν έχει αλλάξει τίποτα ως προς το ποιος έχει πρόσβαση. Το Weaver έχει πλέον ένα απλούστερο μοντέλο, στο οποίο μπορείτε να μεταβείτε όταν είστε έτοιμοι.",
  "next.securityNotice.changesTitle": "Στο νέο μοντέλο",
  "next.securityNotice.changeSignIn":
    "Κάθε πρόγραμμα περιήγησης συνδέεται. Τα δίκτυα που παρέκαμπταν τη σύνδεση καθορίζουν πλέον μόνο πού μπορεί να απομνημονευτεί ένα πρόγραμμα περιήγησης.",
  "next.securityNotice.changeProxies":
    "Τα αξιόπιστα proxy ορίζονται στις Ρυθμίσεις → Ασφάλεια.",
  "next.securityNotice.changeHosts":
    "Οποιοδήποτε όνομα κεντρικού υπολογιστή λειτουργεί χωρίς να αναφέρεται στο WEAVER_HTTP_ALLOWED_HOSTS.",
  "next.securityNotice.stepsTitle": "Για να μεταφέρετε αυτή την εγκατάσταση",
  "next.securityNotice.container":
    "Προσθέστε αυτή τη μεταβλητή στο περιβάλλον του κοντέινερ. Στο Docker Compose:",
  "next.securityNotice.containerAfter":
    "Στη συνέχεια δημιουργήστε ξανά το κοντέινερ με docker compose up -d. Στο Unraid, ορίστε το Access Mode σε authenticated στο πρότυπο του κοντέινερ.",
  "next.securityNotice.windows": "Στο PowerShell, εκτελέστε:",
  "next.securityNotice.windowsAfter":
    "Στη συνέχεια επιλέξτε Exit από το εικονίδιο στην περιοχή ειδοποιήσεων και ξεκινήστε ξανά το Weaver από το μενού Έναρξη.",
  "next.securityNotice.macos": "Στο Τερματικό, εκτελέστε:",
  "next.securityNotice.macosAfter":
    "Στη συνέχεια επιλέξτε Quit Weaver από το εικονίδιο στη γραμμή μενού και ανοίξτε ξανά το Weaver. Για Homebrew, εκτελέστε αντί γι' αυτό brew services restart weaver-usenet.",
  "next.securityNotice.linux":
    "Προσθέστε αυτή τη γραμμή στην ενότητα [Service] της μονάδας systemd του Weaver ή ορίστε τη μεταβλητή όπου ξεκινά το Weaver:",
  "next.securityNotice.linuxAfter": "Στη συνέχεια επανεκκινήστε το Weaver.",
  "next.securityNotice.other":
    "Ορίστε τη μεταβλητή περιβάλλοντος WEAVER_ACCESS_MODE=authenticated όπου ξεκινά το Weaver και επανεκκινήστε το Weaver.",
  "next.securityNotice.keepsLogin":
    "Τα στοιχεία σύνδεσης και τα κλειδιά API μεταφέρονται και κάθε πρόγραμμα περιήγησης συνδέεται ξανά. Η μετάβαση είναι μόνιμη από εκείνη την εκκίνηση.",
  "next.securityNotice.createsLogin":
    "Αυτή η εγκατάσταση δεν έχει στοιχεία σύνδεσης, οπότε μετά την επανεκκίνηση το Weaver ανοίγει τη ρύθμιση για να δημιουργηθούν.",
  "next.securityNotice.guide": "Διαβάστε τον οδηγό",
  "next.securityNotice.dismiss": "Εντάξει",
  "next.securityNotice.dismissFailed":
    "Δεν ήταν δυνατή η αποθήκευση: {{message}}",
  "next.schedules.pauseAll": "Παύση κάθε εισαγωγής",
  "next.schedules.pausePost": "Παύση μετεπεξεργασίας",
  "next.schedules.resumePost": "Συνέχιση μετεπεξεργασίας",
  "next.schedules.serverActive": "Ορισμός διαθεσιμότητας διακομιστή",
  "next.schedules.quotaMetering": "Ορισμός μέτρησης ποσόστωσης",
  "next.schedules.pruneHistory": "Περικοπή ιστορικού",
  "next.schedules.trackPost": "Μετεπεξεργασία",
  "next.schedules.trackQuota": "Μέτρηση ποσόστωσης",
  "next.schedules.trackServers": "Διακομιστές",
  "next.schedules.trackOneShot": "Εφάπαξ ενέργειες",
  "next.schedules.scriptTimeHelp":
    "Τοπική ώρα. HH:MM ή *:MM για κάθε ώρα· διαχωρίστε πολλές με κόμματα.",
  "next.schedules.runAtStartup": "Εκτέλεση και κατά την εκκίνηση",
  "next.schedules.trackNote":
    "τοπική ώρα · ισχύει μέχρι τον επόμενο κανόνα της ομάδας",
  "next.schedules.oneShotNote": "τοπική ώρα · εκτελείται μία φορά κάθε φορά",
  "next.schedules.deleteFilesOf": "{{kind}}: διαγραφή και των αρχείων",
  "next.schedules.hourly": "Κάθε ώρα",
  "next.schedules.minute": "Λεπτό της ώρας",
  "next.schedules.multipleTimes": "Πολλές φορές",
  "next.schedules.server": "Διακομιστής",
  "next.schedules.chooseServer": "Επιλογή διακομιστή",
  "next.schedules.serverEnabled": "Διακομιστής ενεργός",
  "next.schedules.pruneFailed": "Αποτυχημένες",
  "next.schedules.pruneCompleted": "Ολοκληρωμένες",
  "next.schedules.pruneCancelled": "Ακυρωμένες",
  "next.schedules.deleteFiles": "Διαγραφή και των αρχείων",
  "next.schedules.oneShotHelp":
    "Οι εκτελέσεις που χάθηκαν όσο ήταν σταματημένο παραλείπονται.",
  "next.schedules.multipleTimesHelp":
    "Προαιρετικό, χωρισμένο με κόμματα. Αντικαθιστούν τη μία ώρα παραπάνω.",
  "next.schedules.pauseAllHelp":
    "Θέτει σε παύση τις λήψεις, τη σάρωση του φακέλου παρακολούθησης και το RSS. Η συνέχιση τερματίζει αυτή την αναστολή. Η μετεπεξεργασία συνεχίζεται.",
  "next.schedules.postHelp":
    "Η εργασία σε εξέλιξη ολοκληρώνεται· νέες επαληθεύσεις, επιδιορθώσεις, αποσυμπιέσεις, μετακινήσεις και σενάρια περιμένουν μέχρι τη συνέχιση.",
  "next.schedules.serverHelp":
    "Αποθηκεύει την ένδειξη ενεργού χωρίς δοκιμή σύνδεσης και επαναφορτώνει τις συνδέσεις όλων των διακομιστών.",
  "next.schedules.quotaHelp":
    "Η κίνηση που δεν μετριέται παραμένει στα στατιστικά αλλά δεν υπολογίζεται ποτέ στο όριο. Το όριο που έχετε ρυθμίσει μένει αμετάβλητο.",
  "next.schedules.pruneWarning":
    "Η περικοπή του ιστορικού ολοκληρωμένων αφαιρεί την προστασία από διπλότυπα.",
  "next.schedules.pruneFilesWarning":
    "Η διαγραφή ολοκληρωμένων αρχείων αφαιρεί και τον κατάλογο τελικής εξόδου.",
  "next.backup.storage": "Αποθήκευση αντιγράφων ασφαλείας",
  "next.backup.customPath": "Προσαρμοσμένη διαδρομή αντιγράφων ασφαλείας",
  "next.backup.saveStorage": "Αποθήκευση διαδρομής",
  "next.backup.automatic": "Αυτόματα αντίγραφα ασφαλείας",
  "next.backup.retention":
    "Διατηρούνται τρία αντίγραφα ασφαλείας από αυτή την έκδοση και ένα από την προηγούμενη. Τα χειροκίνητα αντίγραφα διατηρούνται μέχρι να διαγραφούν.",
  "next.backup.verifyAccountPassword":
    "Επιβεβαιώστε τον κωδικό πρόσβασης του λογαριασμού σας για να συνεχίσετε. Πρόκειται για τον κωδικό σύνδεσης, όχι για το κλειδί κρυπτογράφησης της αρχειοθήκης.",
  "next.backup.autoEnabled": "Ενεργοποίηση αυτόματων αντιγράφων ασφαλείας",
  "next.backup.dailyTime": "Ημερήσια ώρα (τοπική)",
  "next.backup.autoKey": "Κλειδί αυτόματων αντιγράφων ασφαλείας",
  "next.backup.keyPresent":
    "Υπάρχει αποθηκευμένο κλειδί. Εισαγάγετε νέο κλειδί για αντικατάσταση.",
  "next.backup.keyAbsent":
    "Ορίστε ένα κλειδί με τουλάχιστον 8 χαρακτήρες που δεν είναι κενά πριν από την ενεργοποίηση.",
  "next.backup.clearKey": "Εκκαθάριση κλειδιού αυτόματων αντιγράφων ασφαλείας",
  "next.backup.nextRun": "Επόμενη εκτέλεση",
  "next.backup.notScheduled": "Δεν έχει προγραμματιστεί",
  "next.backup.saveAutomatic":
    "Αποθήκευση ρυθμίσεων αυτόματων αντιγράφων ασφαλείας",
  "next.backup.stored": "Αποθηκευμένα αντίγραφα ασφαλείας",
  "next.backup.trigger": "Έναυσμα",
  "next.backup.status": "Κατάσταση",
  "next.backup.size": "Μέγεθος",
  "next.backup.version": "Έκδοση",
  "next.backup.actions": "Ενέργειες",
  "next.backup.triggerAuto": "Αυτόματο",
  "next.backup.triggerManual": "Χειροκίνητο",
  "next.backup.ready": "Έτοιμο",
  "next.backup.creating": "Δημιουργία",
  "next.backup.failed": "Απέτυχε",
  "next.backup.downloadStored": "Λήψη",
  "next.backup.deleteStored": "Διαγραφή αντιγράφου ασφαλείας",
  "next.backup.deleteBody":
    "Διαγραφή αυτής της αποθηκευμένης αρχειοθήκης και των μεταδεδομένων της;",
  "next.backup.createStored": "Δημιουργία χωρίς λήψη",
  // Networking
  "next.networking.saved": "Αποθηκεύτηκε",
  "next.networking.killSwitch": "Kill switch",
  "next.networking.requestFailed": "Το αίτημα απέτυχε",
  "next.networking.loadFailed": "Δεν ήταν δυνατή η φόρτωση της δικτύωσης",
  "next.networking.retry": "Επανάληψη",
  "next.networking.loading": "Ανάγνωση διεπαφών εξόδου, proxy και διαδρομών.",
  "next.networking.bridgeNotice":
    "Η δικτύωση γέφυρας κοντέινερ εκθέτει τις διεπαφές του κοντέινερ. Χρησιμοποιήστε δικτύωση host ή συνδέστε πολλά δίκτυα κοντέινερ για να επιλέξετε ανεξάρτητες συνδέσεις.",
  "next.networking.liveUnavailable":
    "Οι ζωντανές ενημερώσεις δεν είναι διαθέσιμες. Εμφανίζεται η τελευταία κατάσταση που λήφθηκε.",
  "next.networking.close": "Κλείσιμο",
  "next.networking.enabled": "Ενεργό",
  "next.networking.disabled": "απενεργοποιημένο",
  "next.networking.unlimited": "Απεριόριστο",
  "next.networking.proxyNumber": "Proxy #{{id}}",
  "next.networking.legCount.one": "{{count}} σκέλος",
  "next.networking.legCount.other": "{{count}} σκέλη",
  "next.networking.defaultOutbound": "Προεπιλεγμένη εξερχόμενη",
  "next.networking.state.up": "Σε λειτουργία",
  "next.networking.state.down": "Εκτός λειτουργίας",
  "next.networking.state.probing": "Ανίχνευση",
  "next.networking.state.blocked": "Αποκλεισμένο",
  "next.networking.state.idle": "Αδρανές",
  "next.networking.state.unknown": "Άγνωστο",
  "next.networking.state.active": "Ενεργό",
  "next.networking.state.cooldown": "Σε ανάπαυλα",
  "next.networking.state.failing": "Αποτυγχάνει",
  "next.networking.state.standby": "Σε αναμονή",
  "next.networking.state.pinned": "Καρφιτσωμένο",
  "next.networking.state.suspect": "Ύποπτο",
  "next.networking.state.challenger": "Διεκδικητής",
  "next.networking.state.ready": "Έτοιμο",
  "next.networking.state.unmeasured": "Χωρίς μέτρηση",
  "next.networking.state.disabled": "Απενεργοποιημένο",
  "next.networking.state.unreached": "Μη προσβάσιμο",
  "next.networking.binding.system": "Δρομολόγηση συστήματος",
  "next.networking.binding.interface": "Διεπαφή δικτύου",
  "next.networking.binding.sourceAddress": "Διεύθυνση προέλευσης",
  "next.refusal.EGRESS_NAME_LENGTH":
    "Το όνομα μιας εξόδου χρειάζεται 1 έως 128 χαρακτήρες.",
  "next.refusal.EGRESS_SYSTEM_IMMUTABLE":
    "Η έξοδος System δεν μπορεί να μετονομαστεί, να δεσμευτεί ξανά ή να απενεργοποιηθεί.",
  "next.refusal.EGRESS_SYSTEM_BINDING_RESERVED":
    "Μόνο η έξοδος System μπορεί να χρησιμοποιήσει τη δέσμευση System.",
  "next.refusal.EGRESS_INTERFACE_NAME_INVALID":
    "Εισαγάγετε ένα έγκυρο όνομα διεπαφής.",
  "next.refusal.EGRESS_INTERFACE_NAME_REQUIRED": "Εισαγάγετε όνομα διεπαφής.",
  "next.refusal.EGRESS_INTERFACE_BINDING_UNSUPPORTED":
    "Τα Windows δεν μπορούν να δεσμευτούν σε διεπαφή. Χρησιμοποιήστε διεύθυνση προέλευσης.",
  "next.refusal.EGRESS_SOURCE_ADDRESS_REQUIRED":
    "Εισαγάγετε διεύθυνση προέλευσης.",
  "next.refusal.EGRESS_SOURCE_ADDRESS_INVALID":
    "Η διεύθυνση προέλευσης δεν είναι έγκυρη διεύθυνση IP.",
  "next.refusal.EGRESS_SOURCE_ADDRESS_NOT_UNICAST":
    "Η διεύθυνση προέλευσης πρέπει να είναι η διεύθυνση ενός μόνο κεντρικού υπολογιστή.",
  "next.refusal.EGRESS_QUOTA_LIMIT_TOO_LARGE":
    "Το όριο ποσόστωσης είναι πολύ μεγάλο.",
  "next.refusal.EGRESS_QUOTA_SOFT_ABOVE_HARD":
    "Το ήπιο όριο αποστολής δεν πρέπει να υπερβαίνει το αυστηρό όριο.",
  "next.refusal.BANDWIDTH_LIMIT_TOO_LARGE":
    "Το όριο ταχύτητας είναι πολύ μεγάλο.",
  "next.refusal.BANDWIDTH_SPLIT_RANGE":
    "Μια κατανομή εύρους ζώνης δίνει στο Usenet από 1% έως 99%.",
  "next.refusal.TORRENT_ROUTE_LEGS": "Μια διαδρομή torrent έχει ένα σκέλος.",
  "next.refusal.TORRENT_ROUTE_EXITS":
    "Μια διαδρομή torrent έχει το πολύ οκτώ σημεία εξόδου.",
  "next.refusal.EGRESS_QUOTA_RESET_TIME_RANGE":
    "Η ώρα μηδενισμού της ποσόστωσης είναι εκτός εύρους.",
  "next.refusal.EGRESS_QUOTA_RESET_DAY_RANGE":
    "Η μηνιαία ημέρα μηδενισμού πρέπει να είναι από 1 έως 31.",
  "next.refusal.EGRESS_SPEED_LIMIT_TOO_LARGE":
    "Το όριο ταχύτητας είναι πολύ μεγάλο.",
  "next.refusal.EGRESS_NOT_FOUND": "Αυτή η έξοδος δεν υπάρχει πλέον.",
  "next.refusal.EGRESS_SYSTEM_UNDELETABLE":
    "Η έξοδος System δεν μπορεί να διαγραφεί.",
  "next.refusal.EGRESS_IN_USE":
    "Μια διαδρομή χρησιμοποιεί ακόμα αυτή την έξοδο.",
  "next.refusal.POOL_NAME_LENGTH":
    "Το όνομα μιας δεξαμενής χρειάζεται 1 έως 128 χαρακτήρες.",
  "next.refusal.POOL_MEMBER_COUNT": "Μια δεξαμενή δέχεται το πολύ 16 proxy.",
  "next.refusal.POOL_PROXY_REPEATED":
    "Ένα proxy μπορεί να υπάρχει σε μια δεξαμενή μόνο μία φορά.",
  "next.refusal.POOL_PROXY_MISSING":
    "Ένα proxy αυτής της δεξαμενής δεν υπάρχει πλέον.",
  "next.refusal.POOL_MEMBER_KIND_MISMATCH":
    "Κάθε proxy μιας δεξαμενής πρέπει να είναι του τύπου της δεξαμενής.",
  "next.refusal.POOL_NOT_FOUND": "Αυτή η δεξαμενή δεν υπάρχει πλέον.",
  "next.refusal.POOL_IN_USE":
    "Μια διαδρομή χρησιμοποιεί ακόμα αυτή τη δεξαμενή.",
  "next.refusal.POOL_EDIT_REPEATS_PROXY":
    "Μια διαδρομή που χρησιμοποιεί αυτή τη δεξαμενή χρησιμοποιεί ήδη ένα από αυτά τα proxy.",
  "next.refusal.POOL_IN_USE_EMPTY":
    "Μια διαδρομή χρησιμοποιεί αυτή τη δεξαμενή, οπότε χρειάζεται τουλάχιστον ένα proxy.",
  "next.refusal.ROUTE_LEG_COUNT": "Χρησιμοποιήστε από ένα έως οκτώ σκέλη.",
  "next.refusal.ROUTE_LEG_WEIGHT_RANGE":
    "Το βάρος κάθε σκέλους πρέπει να είναι από 1 έως 100.",
  "next.refusal.ROUTE_LEG_WEIGHT_SUM":
    "Τα βάρη των σκελών πρέπει να αθροίζουν 100%.",
  "next.refusal.ROUTE_LADDER_RUNG_COUNT":
    "Μια κλίμακα proxy χρειάζεται μία έως οκτώ βαθμίδες.",
  "next.refusal.ROUTE_CHAIN_LENGTH": "Μια αλυσίδα χρειάζεται δύο ή τρία proxy.",
  "next.refusal.ROUTE_EGRESS_MISSING":
    "Η διαδρομή χρησιμοποιεί έξοδο που δεν υπάρχει πλέον.",
  "next.refusal.ROUTE_EGRESS_DISABLED":
    "Η διαδρομή χρησιμοποιεί απενεργοποιημένη έξοδο.",
  "next.refusal.ROUTE_POOL_MISSING":
    "Η διαδρομή χρησιμοποιεί δεξαμενή που δεν υπάρχει πλέον.",
  "next.refusal.ROUTE_POOL_EMPTY":
    "Η διαδρομή χρησιμοποιεί δεξαμενή χωρίς proxy.",
  "next.refusal.ROUTE_PROXY_MISSING":
    "Η διαδρομή χρησιμοποιεί proxy που δεν υπάρχει πλέον.",
  "next.refusal.ROUTE_CHAIN_TRANSPORT":
    "Τα WireGuard και HTTP/3 μπορούν να είναι μόνο το πρώτο proxy μιας αλυσίδας· το WireGuard μπορεί επίσης να ακολουθεί WireGuard.",
  "next.refusal.ROUTE_PROXY_REPEATED":
    "Ένα proxy μπορεί να εμφανίζεται μόνο μία φορά σε μια κλίμακα proxy, μετρώντας δεξαμενές και αλυσίδες.",
  "next.refusal.ROUTE_PROXY_COUNT":
    "Μια διαδρομή μπορεί να χρησιμοποιεί το πολύ οκτώ proxy.",
  "next.refusal.ROUTE_HAS_ADVANCED_LEGS":
    "Επεξεργαστείτε αυτή τη διαδρομή στη Δικτύωση.",
  "next.refusal.ROUTE_CONSUMER_NOT_FOUND": "Αυτή η διαδρομή δεν υπάρχει πλέον.",
  "next.refusal.WIREGUARD_PROXY_PATH_CONFLICT":
    "Ένα proxy WireGuard μπορεί να φτάσει σε μια έξοδο από μία μόνο διαδρομή.",
  "next.refusal.WIREGUARD_INSTANCE_LIMIT":
    "Αυτές οι διαδρομές χρειάζονται {{required}} στιγμιότυπα WireGuard· αυτός ο κεντρικός υπολογιστής επιτρέπει {{limit}}.",
  "next.refusal.PROXY_NAME_LENGTH":
    "Το όνομα ενός proxy χρειάζεται 1 έως 128 χαρακτήρες.",
  "next.refusal.PROXY_ENDPOINT_INVALID":
    "Εισαγάγετε έγκυρο κεντρικό υπολογιστή και θύρα.",
  "next.refusal.PROXY_TIMEOUT_RANGE":
    "Το χρονικό όριο πρέπει να είναι από 1 έως 300 δευτερόλεπτα.",
  "next.refusal.PROXY_ADDRESS_COUNT":
    "Ένα proxy WireGuard δέχεται το πολύ {{limit}} διευθύνσεις σήραγγας.",
  "next.refusal.PROXY_DNS_SERVER_COUNT":
    "Καταχωρίστε το πολύ {{limit}} διακομιστές DNS.",
  "next.refusal.PROXY_CREDENTIAL_TOO_LARGE":
    "Το διαπιστευτήριο είναι πολύ μεγάλο.",
  "next.refusal.PROXY_SSH_USERNAME_REQUIRED": "Το SSH χρειάζεται όνομα χρήστη.",
  "next.refusal.PROXY_SSH_KEY_REQUIRED":
    "Το SSH χρειάζεται ιδιωτικό κλειδί Ed25519 ή ML-DSA.",
  "next.refusal.PROXY_SSH_PASSWORD_UNSUPPORTED":
    "Το SSH δέχεται ιδιωτικό κλειδί Ed25519 ή ML-DSA, όχι κωδικό πρόσβασης.",
  "next.refusal.ROUTE_I2P_LAST_HOP":
    "Ένα proxy I2P μπορεί να είναι μόνο το τελευταίο proxy μιας αλυσίδας.",
  "next.refusal.ROUTE_I2P_TORRENT_ONLY":
    "Μόνο μια διαδρομή torrent μπορεί να χρησιμοποιεί proxy I2P.",
  "next.refusal.ROUTE_I2P_NOT_MIXED":
    "Μια διαδρομή που χρησιμοποιεί I2P μπορεί να χρησιμοποιεί μόνο διακομιστές μεσολάβησης I2P, χωρίς απευθείας διαδρομή.",
  "next.i2p.fetch.unreachable":
    "Η εξερχόμενη διαδρομή δεν έφτασε στην αρχική λίστα I2P.",
  "next.i2p.fetch.notPublished": "Η αρχική λίστα I2P δεν έχει δημοσιευτεί.",
  "next.i2p.fetch.status":
    "Ο διακομιστής της αρχικής λίστας I2P απάντησε με μη αναμενόμενη κατάσταση HTTP.",
  "next.i2p.fetch.signature":
    "Η αρχική λίστα I2P απέτυχε στον έλεγχο υπογραφής.",
  "next.i2p.fetch.older":
    "Η αρχική λίστα I2P που προσφέρεται είναι παλαιότερη από μία που έχει ήδη δει αυτό το Weaver.",
  "next.i2p.conflict.changeInProgress":
    "Μια άλλη αλλαγή του δρομολογητή I2P εφαρμόζεται ακόμη. Δοκιμάστε ξανά όταν ολοκληρωθεί.",
  "next.i2p.conflict.stopping":
    "Ο δρομολογητής I2P τερματίζεται. Δοκιμάστε ξανά μετά την επανεκκίνηση του Weaver.",
  "next.i2p.route.noPath":
    "Καμία αποθηκευμένη διαδρομή δεν καταλήγει σε ενεργό διακομιστή μεσολάβησης με ενσωματωμένο I2P.",
  "next.i2p.route.pathsDiffer":
    "Όλοι οι διακομιστές μεσολάβησης με ενσωματωμένο I2P πρέπει να προσεγγίζονται από την ίδια διαδρομή.",
  "next.i2p.route.discoveryNeedsDirectPath":
    "Η εύρεση του δημόσιου τελικού σημείου απαιτεί άμεση διαδρομή σε ενεργή έξοδο.",
  "next.i2p.route.listenPortDiffers":
    "Σε άμεση διαδρομή, η θύρα ακρόασης πρέπει να είναι η θύρα του δημόσιου τελικού σημείου.",
  "next.i2p.route.endpointNotPublic":
    "Το δημόσιο τελικό σημείο πρέπει να είναι δημόσια διεύθυνση με μη προνομιακή θύρα.",
  "next.i2p.route.pathDisabled":
    "Η έξοδος της ενσωματωμένης διαδρομής I2P, ή ένας διακομιστής μεσολάβησης σε αυτήν, είναι ανενεργή ή έχει αφαιρεθεί.",
  "next.i2p.route.exitUnfit":
    "Ο τελευταίος διακομιστής μεσολάβησης της ενσωματωμένης διαδρομής I2P δεν μπορεί να μεταφέρει το δημόσιο τελικό σημείο.",
  "next.i2p.route.dnsProfileUnfit":
    "Το προφίλ DNS του δρομολογητή I2P δεν μπορεί να βρει τις διευθύνσεις των διακομιστών μεσολάβησης.",
  "next.i2p.route.endpointMissing":
    "Ένας δημοσιευμένος αναμεταδότης χρειάζεται δημόσιο τελικό σημείο.",
  "next.i2p.route.endpointStale":
    "Το δημόσιο τελικό σημείο αποθηκεύτηκε για άλλη διαδρομή.",
  "next.i2p.route.familyDiffers":
    "Η οικογένεια διευθύνσεων του δημόσιου τελικού σημείου δεν είναι του αναμεταδότη.",
  "next.i2p.route.firewalled":
    "Ένας δρομολογητής πίσω από τείχος προστασίας δεν μπορεί να δημοσιεύσει αναμεταδότη.",
  "next.refusal.I2P_BUILTIN_UNAVAILABLE":
    "Ο ενσωματωμένος δρομολογητής I2P δεν είναι διαθέσιμος σε αυτή τη διαδρομή.",
  "next.refusal.I2P_BUILTIN_PATH_CONFLICT":
    "Όλοι οι μεσολαβητές με ενσωματωμένο I2P πρέπει να χρησιμοποιούν την ίδια έξοδο, αλυσίδα μεσολαβητών και προφίλ DNS για την εκκίνηση.",
  "next.refusal.I2P_BOOTSTRAP_DNS_REQUIRED":
    "Επιλέξτε προφίλ DNS για τον δρομολογητή I2P πριν αποδεχτείτε πηγές HTTPS.",
  "next.refusal.PROXY_I2P_CREDENTIAL_UNSUPPORTED":
    "Ένα proxy I2P δεν δέχεται διαπιστευτήρια.",
  "next.refusal.PROXY_I2P_QUANTITY_RANGE":
    "Ο αριθμός σηράγγων I2P πρέπει να είναι από {{min}} έως {{max}}.",
  "next.refusal.PROXY_I2P_LENGTH_RANGE":
    "Τα άλματα I2P πρέπει να είναι από {{min}} έως {{max}}.",
  "next.refusal.PROXY_I2P_VARIANCE_RANGE":
    "Η διακύμανση αλμάτων I2P πρέπει να είναι από {{min}} έως {{max}}.",
  "next.refusal.PROXY_SOCKS5_PASSWORD_NEEDS_USERNAME":
    "Ένας κωδικός SOCKS5 χρειάζεται όνομα χρήστη.",
  "next.refusal.PROXY_SOCKS5_CREDENTIAL_LENGTH":
    "Τα διαπιστευτήρια SOCKS5 πρέπει να χωρούν σε 255 byte.",
  "next.refusal.PROXY_HTTP_USERNAME_COLON":
    "Το όνομα χρήστη ενός proxy HTTP δεν μπορεί να περιέχει άνω και κάτω τελεία.",
  "next.refusal.PROXY_HTTP3_PASSWORD_NEEDS_USERNAME":
    "Ένας κωδικός HTTP/3 χρειάζεται όνομα χρήστη.",
  "next.refusal.PROXY_DNS_SERVER_INVALID":
    "Οι διακομιστές DNS πρέπει να είναι διευθύνσεις IP.",
  "next.refusal.PROXY_DNS_SERVERS_REQUIRED":
    "Μια ρύθμιση DNS όπου απαντούν οι καταχωρισμένοι διακομιστές χρειάζεται τουλάχιστον έναν.",
  "next.refusal.PROXY_DNS_TLS_NAME_INVALID":
    "Το όνομα TLS ενός διακομιστή DNS πρέπει να είναι έγκυρο όνομα κεντρικού υπολογιστή.",
  "next.refusal.PROXY_DNS_URL_INVALID":
    "Ένας διακομιστής DNS over HTTPS χρειάζεται URL https με διεύθυνση IP και διαδρομή.",
  "next.refusal.PROXY_DNS_URL_HOSTNAME":
    "Ένας διακομιστής DNS over HTTPS που ορίζεται με όνομα κεντρικού υπολογιστή χρειάζεται και τη διεύθυνση IP του.",
  "next.refusal.PROXY_DNS_PLAIN_AFTER_ENCRYPTED":
    "Ένας μη κρυπτογραφημένος διακομιστής DNS δεν μπορεί να ακολουθεί έναν κρυπτογραφημένο.",
  "next.refusal.PROXY_DNS_SERVER_DUPLICATE":
    "Κάθε διακομιστής DNS καταχωρίζεται μόνο μία φορά.",
  "next.refusal.DNS_LIST_NAME_LENGTH":
    "Το όνομα μιας λίστας διακομιστών πρέπει να έχει 1 έως 128 χαρακτήρες.",
  "next.refusal.DNS_LIST_NOT_FOUND":
    "Αυτή η λίστα διακομιστών δεν υπάρχει πλέον.",
  "next.refusal.DNS_LIST_LIMIT_REACHED":
    "Δεν μπορούν να προστεθούν άλλες λίστες διακομιστών.",
  "next.refusal.DNS_LIST_IN_USE":
    "Αυτά τα προφίλ DNS χρησιμοποιούν ακόμα αυτή τη λίστα: {{profiles}}.",
  "next.refusal.DNS_PROFILE_NAME_LENGTH":
    "Το όνομα ενός προφίλ DNS πρέπει να έχει 1 έως 128 χαρακτήρες.",
  "next.refusal.DNS_PROFILE_NOT_FOUND": "Αυτό το προφίλ DNS δεν υπάρχει πλέον.",
  "next.refusal.DNS_PROFILE_LIMIT_REACHED":
    "Δεν μπορούν να προστεθούν άλλα προφίλ DNS.",
  "next.refusal.DNS_PROFILE_BUILT_IN":
    "Το προφίλ System είναι ενσωματωμένο και δεν μπορεί να αλλάξει ή να διαγραφεί.",
  "next.refusal.DNS_PROFILE_IN_USE":
    "Αυτές οι διαδρομές ακολουθούν ακόμα αυτό το προφίλ: {{routes}}. Επιλέξτε πρώτα άλλο προφίλ για αυτές.",
  "next.refusal.DNS_PROFILE_KIND":
    "Οι διαδρομές ακολουθούν το System ή ένα προφίλ διαδρομής, και τα proxy εντοπίζονται με το System ή ένα προφίλ ονόματος proxy.",
  "next.refusal.DNS_PROFILE_PROXY_NAME_INVALID":
    "Σε ένα προφίλ ονόματος proxy απαντά το σύστημα ή το Weaver, ρωτώντας τους καταχωρισμένους διακομιστές από την έξοδο.",
  "next.refusal.DNS_PROFILE_KIND_IMMUTABLE":
    "Ένα προφίλ παραμένει του τύπου με τον οποίο δημιουργήθηκε. Δημιουργήστε αντί γι' αυτό νέο προφίλ του άλλου τύπου.",
  "next.refusal.DNS_PROFILE_KIND_REQUIRED":
    "Ένα νέο προφίλ δηλώνει αν το επιλέγουν διαδρομές ή proxy.",
  "next.refusal.DNS_PROFILE_LIST_REQUIRED":
    "Όταν απαντά το Weaver, επιλέξτε λίστα διακομιστών.",
  "next.refusal.DNS_PROFILE_TRUST_INVALID":
    "Οι απαντήσεις του συστήματος γίνονται δεκτές όπως στάλθηκαν· του proxy γίνονται δεκτές όπως στάλθηκαν ή επικυρώνονται εδώ.",
  "next.refusal.DNS_PROFILE_NEEDS_PROXY":
    "Αυτές οι διαδρομές έχουν απευθείας σκέλος ή απευθείας εναλλακτική, όπου το proxy δεν μπορεί να απαντήσει σε DNS: {{routes}}. Δώστε σε καθεμία ένα proxy ή ενεργοποιήστε το «Ερώτηση στο σύστημα» για σκέλος χωρίς proxy στο προφίλ.",
  "next.refusal.DNS_PROFILE_NEEDS_WIREGUARD":
    "Μόνο οι απαντήσεις ενός proxy WireGuard μπορούν να επικυρωθούν εδώ, και αυτές οι διαδρομές έχουν απευθείας σκέλος, απευθείας εναλλακτική ή άλλου τύπου proxy: {{routes}}.",
  "next.refusal.DNS_PROFILE_NEEDS_TUNNEL_DNS":
    "Σε αυτές τις διαδρομές το DNS απαντά το proxy: {{routes}}. Αυτά τα proxy WireGuard τους δεν καταχωρίζουν διακομιστές DNS για τη σήραγγά τους: {{proxies}}. Προσθέστε σε καθένα τους διακομιστές DNS της σήραγγας ή επιλέξτε άλλο προφίλ.",
  "next.refusal.PROXY_KIND_IMMUTABLE":
    "Ο τύπος ενός proxy δεν μπορεί να αλλάξει. Προσθέστε αντί γι' αυτό νέο proxy.",
  "next.refusal.PROXY_LIMIT_REACHED": "Μπορούν να υπάρχουν το πολύ 128 proxy.",
  "next.refusal.PROXY_KIND_LOCKED_BY_POOL":
    "Ο τύπος ενός proxy δεν μπορεί να αλλάξει όσο βρίσκεται σε δεξαμενή.",
  "next.refusal.PROXY_REVISION_CHANGED":
    "Αυτό το proxy άλλαξε αλλού. Ανοίξτε το ξανά και δοκιμάστε ξανά.",
  "next.refusal.PROXY_NOT_FOUND": "Αυτό το proxy δεν υπάρχει πλέον.",
  "next.refusal.PROXY_IN_POOL":
    "Αυτό το proxy βρίσκεται σε δεξαμενή. Αφαιρέστε το πρώτα από τη δεξαμενή.",
  "next.refusal.PROXY_IN_USE": "Μια διαδρομή χρησιμοποιεί ακόμα αυτό το proxy.",
  "next.refusal.PROXY_HOST_KEY_NOT_SSH":
    "Μόνο τα proxy SSH έχουν κλειδί κεντρικού υπολογιστή.",
  "next.refusal.SPEED_TEST_ALREADY_RUNNING":
    "Η δοκιμή ταχύτητας {{runId}} εκτελείται ακόμα.",
  "next.refusal.SPEED_TEST_QUEUE_BUSY":
    "Η τελευταία δοκιμή ταχύτητας αποδεσμεύει ακόμα την ουρά.",
  "next.refusal.SPEED_TEST_USENET_NEEDS_SERVER":
    "Μια ροή μπορεί να εκτελέσει μόνο δοκιμή εύρους ζώνης.",
  "next.refusal.SPEED_TEST_TORRENT_NEEDS_TORRENT_ROUTE":
    "Μόνο μια διαδρομή torrent μπορεί να εκτελέσει δοκιμή torrent.",
  "next.refusal.SPEED_TEST_TORRENTS_OFF": "Τα torrent είναι απενεργοποιημένα.",
  "next.refusal.SPEED_TEST_OVER_I2P":
    "Οι δοκιμές ταχύτητας φτάνουν στο clearnet, και αυτή η διαδρομή φτάνει μόνο στο I2P.",
  "next.refusal.SPEED_TEST_LEG_DOWN_ALL":
    "Αφήστε τουλάχιστον ένα σκέλος σε λειτουργία.",
  "next.refusal.SPEED_TEST_QUOTA_BLOCKED":
    "Η ποσόστωση λήψης έχει εξαντληθεί: {{name}}.",
  "next.refusal.SPEED_TEST_LEASE_REFUSED":
    "Δεν είναι δυνατός ο δανεισμός συνδέσεων από {{name}}: {{reason}}.",
  "next.refusal.TEST_NEEDS_ROUTE":
    "Μια δοκιμή χρειάζεται διαδρομή για να εκτελεστεί.",
  "next.refusal.TEST_TARGET_REQUIRED":
    "Εισαγάγετε κεντρικό υπολογιστή και θύρα για να δοκιμάσετε τη διαδρομή.",
  "next.refusal.TEST_SUBJECT_IN_ROUTE":
    "Η διαδρομή χρησιμοποιεί ένα proxy που δοκιμάζεται. Αφαιρέστε το από τη διαδρομή.",
  "next.refusal.TEST_PATH_COUNT":
    "Μια δοκιμή μπορεί να δοκιμάσει το πολύ {{limit}} διαδρομές. Χρησιμοποιήστε λιγότερες βαθμίδες ή μέλη δεξαμενής.",
  "next.networking.problem.legCount": "Χρησιμοποιήστε από ένα έως οκτώ σκέλη.",
  "next.networking.problem.weights":
    "Τα βάρη των σκελών πρέπει να είναι ακέραια ποσοστά που αθροίζουν 100%.",
  "next.networking.problem.rungCount":
    "Μια κλίμακα proxy χρειάζεται μία έως οκτώ βαθμίδες.",
  "next.networking.problem.rungTarget":
    "Επιλέξτε proxy ή δεξαμενή για κάθε βαθμίδα.",
  "next.networking.problem.chain":
    "Μια αλυσίδα χρειάζεται δύο ή τρία διαφορετικά proxy.",
  "next.networking.problem.egressDisabled":
    "Αυτή η διαδρομή χρησιμοποιεί απενεργοποιημένη έξοδο.",
  "next.networking.problem.proxyRepeated":
    "Μια κλίμακα μπορεί να χρησιμοποιεί κάθε proxy μόνο μία φορά.",
  "next.networking.overview.flow": "Ροή συνδέσεων",
  "next.networking.flow.consumer": "Τελικό σημείο",
  "next.networking.flow.allConsumers": "Όλα τα τελικά σημεία",
  "next.networking.flow.groups": "Ομάδες εξόδων",
  "next.networking.flow.diagram":
    "Οι διεπαφές εξόδου συνδέονται μέσω σκελών διαδρομών και proxy με τα τελικά σημεία",
  "next.networking.flow.egressColumn": "Διεπαφές εξόδου",
  "next.networking.flow.legsColumn": "Διαδρομές",
  "next.networking.flow.proxyColumn": "Proxy",
  "next.networking.flow.consumersColumn": "Τελικά σημεία",
  "next.networking.flow.endpointColumn": "Τελικό σημείο",
  "next.networking.flow.connections": "{{open}}/{{target}} ανοιχτές",
  "next.networking.flow.noSource": "Χωρίς διεύθυνση προέλευσης",
  "next.networking.flow.parkedHold": "σε στάθμευση · αναμονή",
  "next.networking.flow.shareMoved": "το μερίδιο μετακινήθηκε",
  "next.networking.flow.planned": "{{count}} προγραμματισμένες",
  "next.networking.flow.egressLoad": "{{open}} ανοιχτές · {{rate}}",
  "next.networking.flow.editLeg":
    "Επεξεργασία της διαδρομής για {{name}}, σκέλος {{position}}",
  "next.networking.flow.openKillSwitch": "Ορισμός διαδρομής για {{name}}",
  "next.networking.flow.legTitle": "{{name}} · σκέλος {{position}}",
  "next.networking.flow.legShort": "Σκέλος {{position}}",
  "next.networking.flow.legWeight": "{{weight}}%",
  "next.networking.flow.dnsColumn": "Διακομιστές DNS",
  "next.networking.flow.dnsAsk": "DNS",
  "next.networking.flow.dnsRefused": "Χωρίς αναζήτηση",
  "next.networking.flow.dnsWireTls": "DoT",
  "next.networking.flow.dnsWireHttps": "DoH",
  "next.networking.flow.dnsHostCard": "Επιλυτής κεντρικού υπολογιστή",
  "next.networking.flow.dnsHostNote": "Οι διακομιστές του είναι άγνωστοι",
  "next.networking.flow.dnsTunnelCard": "{{proxy}} · DNS σήραγγας",
  "next.networking.flow.dnsTunnelNote": "Μη κρυπτογραφημένο, μέσα στη σήραγγα",
  "next.networking.flow.dnsProxyCard": "{{proxy}} · ο επιλυτής του",
  "next.networking.flow.dnsProxyNote": "Άγνωστο στο Weaver",
  "next.networking.flow.dnsListMissing": "Λίστα διακομιστών",
  "next.networking.flow.dnsSaysHost":
    "{{profile}}: απαντά ο επιλυτής του κεντρικού υπολογιστή. Δεν ελέγχεται τίποτα.",
  "next.networking.flow.dnsSaysFallback":
    "{{profile}}: αυτό το σκέλος δεν έχει proxy στο οποίο να παραδοθούν τα ονόματα, οπότε απαντά ο επιλυτής του κεντρικού υπολογιστή.",
  "next.networking.flow.dnsSaysList":
    "{{profile}}: το Weaver ρωτά τη λίστα {{list}} από {{from}}.",
  "next.networking.flow.dnsSaysListThrough":
    "{{profile}}: το Weaver ρωτά τη λίστα {{list}} μέσω {{proxy}}.",
  "next.networking.flow.dnsSaysTunnel":
    "{{profile}}: το Weaver ρωτά τους διακομιστές DNS της σήραγγας μέσω {{proxy}}.",
  "next.networking.flow.dnsSaysProxy":
    "{{profile}}: το όνομα παραδίδεται στο proxy {{proxy}}, που κάνει την αναζήτηση. Το Weaver δεν μπορεί να δει ή να ελέγξει αυτή την αναζήτηση.",
  "next.networking.flow.dnsSaysValidates":
    "Το Weaver ελέγχει το DNSSEC της απάντησης.",
  "next.networking.flow.dnsRefusedNoProxy":
    "Το προφίλ {{profile}} παραδίδει τα ονόματα στο proxy, και αυτό το σκέλος δεν έχει proxy, οπότε οι συνδέσεις του αποτυγχάνουν.",
  "next.networking.flow.dnsRefusedNoTunnelDns":
    "Το προφίλ {{profile}} ρωτά το DNS σήραγγας του proxy {{proxy}}, που δεν καταχωρίζει διακομιστές, οπότε οι συνδέσεις αυτού του σκέλους αποτυγχάνουν.",
  "next.networking.flow.dnsRefusedValidate":
    "Το προφίλ {{profile}} ελέγχει το DNSSEC, και μόνο οι αναζητήσεις μιας σήραγγας WireGuard μπορούν να ελεγχθούν, οπότε οι συνδέσεις αυτού του σκέλους αποτυγχάνουν.",
  "next.networking.flow.dnsEditProfile": "Επεξεργασία προφίλ DNS {{profile}}",
  "next.networking.flow.dnsEditList":
    "Επεξεργασία λίστας διακομιστών DNS {{list}}",
  "next.networking.flow.fallbackInUse": "Χρήση εφεδρικής",
  "next.networking.flow.fallbacks.one": "{{count}} εφεδρική",
  "next.networking.flow.fallbacks.other": "{{count}} εφεδρικές",
  "next.networking.flow.noFallback": "Χωρίς εφεδρική",
  "next.networking.flow.killSwitchNote":
    "χωρίς proxy, και η απευθείας σύνδεση είναι απενεργοποιημένη",
  "next.networking.flow.pool": "Δεξαμενή",
  "next.networking.flow.poolRung": "{{name}} · δεξαμενή",
  "next.networking.flow.proxy": "proxy",
  "next.networking.flow.poolMembers": "Μέλη δεξαμενής {{name}}",
  "next.networking.flow.memberConnect": "Συνδέεται σε {{ms}} ms",
  "next.networking.flow.memberLatency": "{{ms}} ms",
  "next.networking.flow.memberSpeed": "{{rate}} ανά σύνδεση",
  "next.networking.flow.holding.one": "{{count}} σύνδεση",
  "next.networking.flow.holding.other": "{{count}} συνδέσεις",
  "next.networking.flow.parked": "{{count}} σε στάθμευση",
  "next.networking.flow.expandGroup":
    "Ανοίξτε μια ομάδα εξόδων για να δείτε τα σκέλη της.",
  "next.networking.flow.noLegs":
    "Προσθέστε έναν διακομιστή ή μια ροή για να δείτε τη διαδρομή του.",
  "next.networking.flow.waiting": "Αναμονή για ζωντανό δείγμα",
  "next.networking.flow.emptyTitle": "Τίποτα για σχεδίαση ακόμα",
  "next.networking.flow.emptyBody":
    "Προσθέστε έναν διακομιστή ή μια ροή RSS για να δείτε από πού φεύγουν οι συνδέσεις του.",
  "next.networking.flow.detailConnectionsValue":
    "{{open}} ανοιχτές · {{opening}} ανοίγουν · στόχος {{target}} · {{rate}}",
  "next.networking.flow.detailPin": "Καθήλωση προορισμού",
  "next.networking.flow.noSocket": "Καμία ανοιχτή υποδοχή",
  "next.networking.flow.sourceAddress": "Προέλευση {{address}}",
  "next.networking.flow.publicReported":
    "Δημόσια {{address}} · σύμφωνα με tracker και peer",
  "next.networking.flow.publicChecked":
    "Δημόσια {{address}} · ελέγχθηκε μόλις τώρα",
  "next.networking.flow.publicCheckedVia":
    "Δημόσια {{address}} μέσω {{proxy}} · ελέγχθηκε μόλις τώρα",
  "next.networking.flow.checkPublic": "Έλεγχος δημόσιας διεύθυνσης",
  "next.networking.flow.checkingPublic": "Έλεγχος δημόσιας διεύθυνσης…",
  "next.networking.flow.publicFailed":
    "Ο έλεγχος δημόσιας διεύθυνσης απέτυχε: {{error}}",
  "next.networking.egress.title": "Διεπαφές εξόδου",
  "next.networking.egress.add": "Προσθήκη εξόδου",
  "next.networking.egress.save": "Αποθήκευση εξόδου",
  "next.networking.egress.delete": "Διαγραφή εξόδου",
  "next.networking.egress.deleteBody":
    "Διαγραφή της εξόδου {{name}}; Οι διαδρομές που τη χρησιμοποιούν πρέπει πρώτα να αλλάξουν.",
  "next.networking.egress.section": "Έξοδος",
  "next.networking.egress.newNote":
    "από πού φεύγουν οι συνδέσεις από αυτό το μηχάνημα",
  "next.networking.egress.empty": "Δεν υπάρχουν ακόμα διεπαφές εξόδου.",
  "next.networking.egress.name": "Όνομα",
  "next.networking.egress.bindingColumn": "Δέσμευση / ζωντανές διευθύνσεις",
  "next.networking.egress.binding": "Δέσμευση",
  "next.networking.egress.bindingHelp":
    "Δέσμευση σε διεπαφή με όνομα ή σε μία διεύθυνση προέλευσης.",
  "next.networking.egress.health": "Υγεία",
  "next.networking.egress.limit": "Όριο",
  "next.networking.egress.interface": "Διεπαφή",
  "next.networking.egress.chooseInterface": "Επιλογή διεπαφής",
  "next.networking.egress.missingInterface": "{{name}} · λείπει",
  "next.networking.egress.linkUp": "ενεργή",
  "next.networking.egress.linkDown": "ανενεργή",
  "next.networking.egress.sourceAddress": "Διεύθυνση προέλευσης",
  "next.networking.egress.downloadLimit": "Όριο λήψης",
  "next.attention.egressQuotaReached":
    "Η ποσόστωση λήψης εξαντλήθηκε: {{name}}",
  "next.monitoring.quotaNotEnforced": "δεν επιβάλλεται",
  "next.monitoring.egressLink": "Ρυθμίσεις → Δικτύωση → Έξοδος",
  "next.monitoring.quotaUsed": "Χρήση ποσόστωσης λήψης: {{name}}",
  "next.monitoring.resetsAt": "Μηδενισμός {{time}}",
  "next.quota.sizeRequired":
    "Ορίστε επιτρεπόμενο όγκο πριν ενεργοποιήσετε την ποσόστωση.",
  "next.torrents.seeding": "Seeding",
  "next.torrents.connection": "Σύνδεση",
  "next.torrents.enabled": "Ενεργό",
  "next.torrents.windingDown":
    "Τα torrent είναι απενεργοποιημένα. Τα torrent που εκτελούνται ακόμα αφήνονται να ολοκληρωθούν· δεν προστίθεται νέο torrent.",
  "next.torrents.offTitle": "Απενεργοποίηση torrent",
  "next.torrents.enableButton": "Ενεργοποίηση torrent",
  "next.torrents.enableBody":
    "Τα torrent βρίσκονται σε πρώιμη έκδοση beta· χρησιμοποιήστε τα με δική σας ευθύνη.",
  "next.torrents.offBody":
    "Ορισμένα torrent εκτελούνται ακόμα. Πώς να τερματιστούν; Σε κάθε περίπτωση δεν προστίθεται νέο torrent.",
  "next.torrents.offIdleBody":
    "Δεν εκτελείται κανένα torrent. Τα torrent απενεργοποιούνται τώρα και δεν προστίθεται νέο torrent.",
  "next.torrents.offFinishDownloadsBox": "Ολοκλήρωση ενεργών λήψεων torrent",
  "next.torrents.offFinishDownloadsOn":
    "Τα torrent που κατεβαίνουν ακόμα ολοκληρώνονται πρώτα.",
  "next.torrents.offFinishDownloadsOff":
    "Τα torrent που κατεβαίνουν ακόμα σταματούν τώρα.",
  "next.torrents.offFinishSeedingBox": "Ολοκλήρωση seeding ενεργών εργασιών",
  "next.torrents.offFinishSeedingOff": "Τα torrent σε seeding σταματούν τώρα.",
  "next.torrents.offForceTitle": "Ακύρωση όλων των torrent",
  "next.torrents.offForceBody":
    "Αυτό θα ακυρώσει αναγκαστικά όλα τα torrent και μπορεί να προκαλέσει hit and run σε ιδιωτικούς tracker.",
  "next.torrents.offStopNow": "Διακοπή κάθε δραστηριότητας torrent τώρα",
  "next.torrents.offStopNowNote": "Όλα τα torrent σταματούν αμέσως.",
  "next.torrents.stopNow": "Διακοπή τώρα",
  "next.torrents.finishAllForced":
    "Ένα εξαναγκασμένο torrent, ή ένα χωρίς όριο seeding, κάνει seeding μέχρι το «Διακοπή τώρα».",
  "next.torrents.basePort": "Βασική θύρα",
  "next.torrents.basePortPinnedHelp":
    "Ορίζεται από τη μεταβλητή {{variable}} στο περιβάλλον του Weaver· αλλάξτε τη στην ανάπτυξή σας.",
  "next.torrents.announcePort": "Θύρα ανακοίνωσης",
  "next.torrents.upnp": "UPnP",
  "next.torrents.sslEnabled": "Torrent SSL",
  "next.torrents.sslPort": "Θύρα SSL",
  "next.torrents.sslPortRandom": "Τυχαία",
  "next.torrents.encryption": "Κρυπτογράφηση",
  "next.torrents.dht": "DHT",
  "next.torrents.dhtHelp":
    "Εύρεση peer στο DHT. Όταν είναι απενεργοποιημένο, κανένα torrent δεν το χρησιμοποιεί, ό,τι κι αν λέει ο κανόνας tracker του.",
  "next.torrents.pex": "PEX",
  "next.torrents.pexHelp":
    "Ανταλλαγή λιστών peer με συνδεδεμένα peer. Όταν είναι απενεργοποιημένο, κανένα torrent δεν το χρησιμοποιεί, ό,τι κι αν λέει ο κανόνας tracker του.",
  "next.torrents.lsd": "LSD",
  "next.torrents.lsdHelp":
    "Εύρεση peer στο τοπικό δίκτυο. Όταν είναι απενεργοποιημένο, κανένα torrent δεν το χρησιμοποιεί, ό,τι κι αν λέει ο κανόνας tracker του.",
  "next.torrents.offGlobally": "Απενεργοποιημένο καθολικά",
  "next.torrents.encryptionOff": "Ανενεργή",
  "next.torrents.encryptionAllowed": "Επιτρέπεται",
  "next.torrents.encryptionPreferred": "Προτιμάται",
  "next.torrents.encryptionAlways": "Πάντα",
  "next.torrents.maxActiveDownloads": "Μέγιστες ενεργές λήψεις",
  "next.torrents.dontCountSlowTorrents": "Να μη μετρώνται τα αργά torrent",
  "next.torrents.slowDownloadRate": "Αργός ρυθμός λήψης",
  "next.torrents.slowInactiveTimer": "Χρονόμετρο αργού torrent",
  "next.torrents.maxPeers": "Peer ανά torrent",
  "next.torrents.bittorrent": "BitTorrent",
  "next.torrents.advanced": "Για προχωρημένους",
  "next.torrents.peerTcp": "TCP",
  "next.torrents.peerUtp": "uTP",
  "next.torrents.webrtc": "WebRTC",
  "next.torrents.webrtcHelp":
    "Σύνδεση με ομότιμους WebTorrent μέσω ιχνηλατών WebSocket.",
  "next.torrents.stunServer": "Διακομιστής STUN",
  "next.torrents.stunServerHelp":
    "Εισαγάγετε όνομα:θύρα ή αφήστε το πεδίο κενό για να απενεργοποιήσετε το STUN. Ο διακομιστής βλέπει τη δημόσια διεύθυνση IP της διαδρομής.",
  "next.torrents.preferDownloading": "Προτίμηση κατά τη λήψη",
  "next.torrents.preferSeeding": "Προτίμηση κατά το seeding",
  "next.torrents.connectionsLimit": "Συνολικές συνδέσεις",
  "next.torrents.unchokeSlots": "Θέσεις αποστολής",
  "next.torrents.blocklistEnabled": "Φίλτρο IP",
  "next.torrents.blocklist": "Διαδρομή ή URL φίλτρου IP",
  "next.torrents.filterTrackers": "Εφαρμογή φίλτρου IP στους tracker",
  "next.torrents.bannedIps": "Αποκλεισμένες διευθύνσεις IP",
  "next.torrents.blockPrivilegedPorts":
    "Αποκλεισμός peer σε προνομιούχες θύρες",
  "next.torrents.connectionSpeed": "Εξερχόμενες συνδέσεις ανά δευτερόλεπτο",
  "next.torrents.tcpSendBuffer": "Buffer αποστολής TCP",
  "next.torrents.multipleConnectionsPerIp": "Πολλαπλές συνδέσεις ανά IP",
  "next.torrents.stopTrackerTimeout": "Χρονικό όριο διακοπής tracker",
  "next.torrents.dhtBootstrapNodes": "Κόμβοι εκκίνησης DHT",
  "next.torrents.unpack": "Αποσυμπίεση",
  "next.torrents.unpackInherit": "Κληρονομείται",
  "next.torrents.contentLayout": "Διάταξη περιεχομένου",
  "next.torrents.layoutWeaver": "Φάκελος Weaver",
  "next.torrents.layoutOriginal": "Αρχική",
  "next.torrents.layoutSubfolder": "Δημιουργία υποφακέλου",
  "next.torrents.layoutNoSubfolder": "Χωρίς δημιουργία υποφακέλου",
  "next.torrents.incompleteDir": "Φάκελος ημιτελών",
  "next.torrents.portInvalid": "Μια θύρα είναι από 1 έως 65535.",
  "next.torrents.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση των ρυθμίσεων torrent.",
  "next.torrents.trackerRules": "Κανόνες tracker",
  "next.torrents.trackerRule": "Κανόνας tracker",
  "next.torrents.trackerRuleAdd": "Προσθήκη κανόνα",
  "next.torrents.trackerRuleNewNote": "νέος κανόνας tracker",
  "next.torrents.trackerRuleRemoveBody":
    "Τα torrent από αυτόν τον tracker επιστρέφουν στην πολιτική seeding της κατηγορίας τους ή στην καθολική.",
  "next.torrents.trackerRuleName": "Όνομα",
  "next.torrents.trackerRuleHosts": "Κεντρικοί υπολογιστές",
  "next.torrents.trackerRuleHostsNote":
    "Ένα torrent παίρνει αυτόν τον κανόνα όταν ένας από τους tracker του βρίσκεται σε επιλεγμένο κεντρικό υπολογιστή. Οι αλλαγές ισχύουν αμέσως, τόσο για τα torrent που υπάρχουν ήδη όσο και για τα νέα.",
  "next.torrents.trackerRuleHostUnder":
    "και κάθε κεντρικός υπολογιστής κάτω από αυτόν",
  "next.torrents.trackerRuleHostOnly": "μόνο αυτός ο κεντρικός υπολογιστής",
  "next.torrents.trackerRuleHostLocked":
    "ορίζεται από το αρχείο tracker του torrent {{name}}",
  "next.torrents.trackerRuleHostAdd": "Προσθήκη",
  "next.torrents.trackerRuleHostsMore": "{{host}} +{{count}}",
  "next.torrents.trackerRuleHostsNone":
    "Προσθέστε τουλάχιστον έναν κεντρικό υπολογιστή.",
  "next.torrents.trackerRuleFilePrivate":
    "Ιδιωτικό torrent: είναι επιλεγμένος κάθε tracker που αναφέρει.",
  "next.torrents.trackerRuleFilePublic":
    "Δημόσιο torrent: είναι επιλεγμένος μόνο ο κύριος tracker του. Επιλέξτε όσους άλλους πρέπει να καλύπτει ο κανόνας.",
  "next.torrents.trackerRuleHostKnown": "Γνωστός",
  "next.torrents.trackerRuleHostCustom": "Προσαρμοσμένος",
  "next.torrents.trackerRuleHostFile": "Αρχείο torrent",
  "next.torrents.trackerRuleHostChoose": "Επιλογή κεντρικού υπολογιστή",
  "next.torrents.trackerRuleChooseFile": "Επιλογή αρχείου",
  "next.torrents.trackerRuleFileInvalid": "Δεν είναι αρχείο torrent",
  "next.torrents.trackerRuleFileEmpty":
    "Δεν υπάρχουν tracker σε αυτό το αρχείο",
  "next.torrents.trackerRuleGoals": "Στόχοι",
  "next.torrents.trackerRuleNeverPause": "Χωρίς παύση ποτέ",
  "next.torrents.trackerRuleClient": "Ανακοίνωση ως",
  "next.torrents.trackerRuleTorrentRoute":
    "Προσαρμοσμένη διαδρομή δικτύου torrent",
  "next.torrents.trackerRuleType": "Τύπος tracker",
  "next.torrents.trackerRulePrivate": "Ιδιωτικός tracker",
  "next.torrents.trackerRulePublic": "Δημόσιος tracker",
  "next.torrents.trackerRuleAdvanced": "Ρυθμίσεις για προχωρημένους",
  "next.torrents.trackerRuleCovers":
    "Ισχύει για κάθε torrent με tracker σε επιλεγμένο κεντρικό υπολογιστή, και στη συνέχεια για όλους τους tracker και τα peer αυτού του torrent.",
  "next.torrents.trackerRuleEffective": "Σε ισχύ: {{value}}",
  "next.torrents.trackerRuleGoalInherited":
    "Από τις καθολικές ρυθμίσεις seeding",
  "next.torrents.trackerRuleRouteOwn": "Επεξεργασία στις Διαδρομές",
  "next.torrents.trackerRuleDht": "DHT",
  "next.torrents.trackerRulePex": "PEX",
  "next.torrents.trackerRuleLsd": "LSD",
  "next.torrents.trackerRuleForced": "Εξαναγκασμένη εκκίνηση",
  "next.torrents.trackerRuleCertificate": "Πιστοποιητικό SSL",
  "next.torrents.trackerRuleCertificateClear": "Εκκαθάριση",
  "next.torrents.trackerFileImport": "Εισαγωγή αρχείου tracker",
  "next.torrents.trackerFile": "Αρχείο tracker",
  "next.torrents.trackerFilePassword": "Κωδικός πρόσβασης",
  "next.torrents.trackerFilePreview": "Προεπισκόπηση",
  "next.torrents.trackerFileApply": "Εφαρμογή",
  "next.torrents.trackerFileNewRule": "Νέος κανόνας",
  "next.torrents.trackerFileLocked": "Κλειδωμένο",
  "next.torrents.trackerFileRecommended": "Προτείνεται",
  "next.torrents.trackerFileArchivePasswords": "Κωδικοί αρχειοθηκών",
  "next.torrents.trackerFileUnbind": "Αποσύνδεση",
  "next.torrents.trackerFileUnbindBody":
    "Κάθε τιμή παραμένει και μπορείτε να την επεξεργαστείτε.",
  "next.torrents.trackerRuleCertificatePem": "Πιστοποιητικό",
  "next.torrents.trackerRulePrivateKey": "Ιδιωτικό κλειδί",
  "next.torrents.trackerRulesEmpty": "Δεν υπάρχουν κανόνες tracker.",
  "next.torrents.routes": "Διαδρομές",
  "next.torrents.routeDefault": "Προεπιλογή",
  "next.torrents.routeScopes": "Χρησιμοποιείται από",
  "next.torrents.routeListen": "Ακρόαση σε",
  "next.torrents.routeMapping": "Αντιστοίχιση θύρας",
  "next.torrents.routeExternal": "Εξωτερική διεύθυνση",
  "next.torrents.routeExposure": "Έκθεση",
  "next.resolvedBy.LITERAL": "Διεύθυνση",
  "next.resolvedBy.HOST": "DNS κεντρικού υπολογιστή",
  "next.resolvedBy.SERVERS": "Διακομιστές DNS",
  "next.resolvedBy.PROXY": "Proxy",
  "next.resolvedBy.PROXY_SERVERS": "Διακομιστές DNS μέσω proxy",
  "next.exposure.address": "Ο tracker βλέπει",
  "next.exposure.unknown": "Άγνωστο",
  "next.exposure.announcedPort": "Ανακοινωμένη θύρα",
  "next.exposure.inbound": "Εισερχόμενες",
  "next.exposure.udpTrackers": "Tracker UDP",
  "next.exposure.dht": "DHT",
  "next.exposure.utp": "uTP",
  "next.torrents.routeStatus": "Κατάσταση",
  "next.torrents.routeOpen": "Ανοιχτή",
  "next.torrents.routeIdle": "Αδρανής",
  "next.torrents.routeReason.NOT_ASKED_TO_OPEN": "Δεν άνοιξε",
  "next.torrents.routeReason.LEG_DOWN": "Σκέλος εκτός λειτουργίας",
  "next.torrents.routeReason.LEG_MISSING": "Το σκέλος λείπει",
  "next.torrents.routeReason.LEG_REVOKED": "Το σκέλος ανακλήθηκε",
  "next.torrents.routeReason.QUOTA_SILENCED": "Η ποσόστωση εξαντλήθηκε",
  "next.torrents.routeReason.TORRENTS_DISABLED":
    "Τα torrent είναι απενεργοποιημένα",
  "next.torrents.routeReason.LEG_OPEN_FAILED": "Το άνοιγμα του σκέλους απέτυχε",
  "next.torrents.routeReason.STATE_DIRECTORY_FAILED":
    "Ο κατάλογος κατάστασης δεν είναι διαθέσιμος",
  "next.torrents.routeReason.LISTEN_PORT_UNAVAILABLE":
    "Η θύρα ακρόασης δεν είναι διαθέσιμη",
  "next.torrents.routeReason.LISTEN_PORT_BIND_FAILED":
    "Η δέσμευση της θύρας ακρόασης απέτυχε",
  "next.torrents.routeReason.SESSION_STATE_UNREADABLE":
    "Η κατάσταση συνεδρίας δεν διαβάζεται",
  "next.torrents.routeReason.SESSION_BUILD_FAILED":
    "Το άνοιγμα της συνεδρίας απέτυχε",
  "next.torrents.routeReason.UTP_UNAVAILABLE":
    "Μόνο uTP, η διαδρομή δεν έχει uTP",
  "next.torrents.routeReason.BLOCKLIST_FAILED":
    "Η φόρτωση της λίστας αποκλεισμού απέτυχε",
  "next.torrents.routeReason.SESSION_LIMIT": "Συμπληρώθηκε το όριο συνεδριών",
  "next.torrents.routeReason.OPENING": "Άνοιγμα",
  "next.torrents.stated.DISK_SPACE": "Χαμηλός ελεύθερος χώρος στον δίσκο",
  "next.torrents.stated.DISK_TOO_SMALL": "Ο δίσκος είναι πολύ μικρός",
  "next.torrents.stated.DISK_FULL": "Ο δίσκος είναι γεμάτος: μόνο seeding",
  "next.torrents.stated.GOAL_MET": "Ο στόχος seeding επιτεύχθηκε",
  "next.torrents.stated.HELD_MANUAL": "Σε αναμονή λόγω παύσης",
  "next.torrents.stated.HELD_SCHEDULED": "Σε αναμονή λόγω χρονοπρογράμματος",
  "next.torrents.stated.HELD_SPEED_TEST": "Σε αναμονή για δοκιμή ταχύτητας",
  "next.torrents.stated.HELD_WIFI": "Σε αναμονή μέχρι να επανέλθει το Wi-Fi",
  "next.torrents.stated.FETCH_TRACKERS": "Αναζήτηση peer από tracker",
  "next.torrents.stated.FETCH_DISCOVERY":
    "Αναζήτηση peer από tracker, DHT και LSD",
  "next.torrents.stated.FETCH_WAITING": "Κανένα peer από tracker",
  "next.torrents.stated.COPY_FAILED":
    "Σταμάτησε: αδύνατη η αντιγραφή δεδομένων αρχείου",
  "next.torrents.stated.LINKED_FILES":
    "Σταμάτησε: κοινά αρχεία με άλλο torrent",
  "next.torrents.stated.LISTED_FILES":
    "Σταμάτησε: άλλο torrent έχει το ίδιο αρχείο",
  "next.torrents.stated.LISTERS_UNKNOWN":
    "Αναμονή: έλεγχος αν άλλο torrent έχει τα αρχεία",
  "next.torrents.routesEmpty": "Δεν υπάρχουν διαδρομές.",
  "next.seeding.ratioGoal": "Στόχος αναλογίας",
  "next.seeding.seedTimeGoal": "Στόχος χρόνου seeding",
  "next.seeding.inactiveGoal": "Όριο αδρανούς seeding",
  "next.seeding.minutes": "λεπ.",
  "next.seeding.hours": "ώρ.",
  "next.seeding.days": "ημ.",
  "next.seeding.mode": "Απαιτούμενοι στόχοι",
  "next.seeding.modeAny": "Οποιοσδήποτε",
  "next.seeding.modeAll": "Όλοι",
  "next.seeding.action": "Έπειτα",
  "next.seeding.seedTimeCounting": "Μέτρηση χρόνου seeding",
  "next.seeding.countingCumulative": "Όλο το seeding",
  "next.seeding.countingConsecutive": "Τρέχουσα εκτέλεση",
  "next.seeding.continuous": "Συνεχόμενα",
  "next.seeding.actionStop": "Διακοπή",
  "next.seeding.actionRemove": "Αφαίρεση",
  "next.seeding.actionRemoveWithData": "Αφαίρεση με τα δεδομένα",
  "next.seeding.actionSuperSeed": "Super seeding",
  "next.seeding.uploadCap": "Όριο ταχύτητας αποστολής ανά torrent",
  "next.seeding.noGoal": "Χωρίς στόχο",
  "next.seeding.leafInherit": "Κληρονομείται",
  "next.seeding.leafSet": "Ορισμός",
  "next.categories.torrents": "Torrent",
  "next.categories.torrentRoute": "Προσαρμοσμένη διαδρομή δικτύου torrent",
  "next.categories.routeOwn": "Επεξεργασία στις Διαδρομές",
  "next.networking.defaultTorrent": "Προεπιλογή torrent",
  "next.networking.shareDiscovery": "Αναζήτηση διακομιστών SMB",
  "next.networking.deletedRoute": "μια διαγραμμένη διαδρομή",
  "next.networking.torrentCategory": "[Κατηγορία] {{name}}",
  "next.networking.torrentTracker": "[Κανόνας tracker] {{name}}",
  "next.networking.egress.uploadLimit": "Όριο αποστολής",
  "next.bandwidth.downloadLimit": "Όριο λήψης",
  "next.bandwidth.uploadLimit": "Όριο αποστολής",
  "next.bandwidth.split": "Κατανομή εύρους ζώνης",
  "next.bandwidth.splitUsenet": "Usenet",
  "next.bandwidth.splitTorrents": "Torrent {{pct}}%",
  "next.bandwidth.splitTorrentsRate": "Torrent",
  "next.bandwidth.needsDownloadLimit": "Χρειάζεται καθολικό όριο λήψης",
  "next.quota.download": "Λήψη",
  "next.quota.upload": "Αποστολή",
  "next.quota.downloadCap": "Ανώτατο όριο λήψης",
  "next.quota.uploadSoftCap": "Ήπιο όριο αποστολής",
  "next.quota.uploadHardCap": "Αυστηρό όριο αποστολής",
  "next.quota.trickleRate": "Ρυθμός ελάχιστης ροής",
  "next.quota.trickle": "Ελάχιστη ροή",
  "next.quota.stopped": "Σταματημένο",
  "next.monitoring.egressQuotas": "Ποσοστώσεις εξόδων",
  "next.monitoring.noEgressQuota":
    "Καμία έξοδος δεν έχει ποσόστωση. Ορίστε μία στο {{link}}.",
  "next.schedules.speedGlobalUpload": "Καθολικό όριο αποστολής",
  "next.schedules.speedSet": "Όριο",
  "next.protocol.torrent": "Torrent",
  "next.protocol.usenet": "Usenet",
  "next.protocol.type": "Τύπος",
  "next.torrent.removeTitle": "Αφαίρεση torrent",
  "next.torrent.deleteFiles": "Διαγραφή και των αρχείων",
  "next.torrent.unmetGoalTitle": "Ο στόχος seeding δεν επιτεύχθηκε",
  "next.torrent.unmetGoalBody":
    "Ο στόχος seeding δεν έχει επιτευχθεί ακόμα: {{left}}.",
  "next.torrent.removeAnyway": "Αφαίρεση παρ' όλα αυτά",
  "next.torrent.seedingCell": "Αναλογία · αποστολή",
  "next.torrent.force": "Εξαναγκασμός",
  "next.torrent.superSeeding": "Super seeding",
  "next.torrent.superSeedingConfirm":
    "Το super seeding δεν κάνει το seeding σας μεγαλύτερο ή ταχύτερο. Χρησιμοποιήστε το μόνο αν ανεβάζετε εσείς αυτό το torrent, αν το επιτρέπει ο tracker σας ή αν ξέρετε ακριβώς τι κάνετε.",
  "next.torrent.needsCertificate": "Χρειάζεται πιστοποιητικό",
  "next.torrent.checkingResumeData": "Έλεγχος δεδομένων συνέχισης",
  "next.torrent.filesMissing": "Λείπουν αρχεία",
  "next.torrent.unforce": "Άρση εξαναγκασμού",
  "next.torrent.forced": "Εξαναγκασμένο",
  "next.torrent.unforced": "Όχι πλέον εξαναγκασμένο",
  "next.torrent.recheck": "Επανέλεγχος",
  "next.torrent.copyMagnet": "Αντιγραφή συνδέσμου magnet",
  "next.torrent.copiedMagnet.one": "Αντιγράφηκε 1 σύνδεσμος magnet",
  "next.torrent.copiedMagnet.other": "Αντιγράφηκαν {{count}} σύνδεσμοι magnet",
  "next.torrent.noMagnet": "Η επιλογή δεν περιέχει κανένα torrent.",
  "next.torrent.copyMagnetFailed":
    "Δεν ήταν δυνατή η αντιγραφή του συνδέσμου magnet.",
  "next.torrent.recheckBody":
    "Κάθε κομμάτι διαβάζεται από τον δίσκο και ελέγχεται ξανά.",
  "next.torrent.filesMissingBody":
    "Τα αρχεία αυτού του torrent δεν βρίσκονται στον φάκελό του, οπότε δεν μπορεί να συνεχίσει. Επαναφέρετε τα αρχεία ή μετακινήστε το torrent στον φάκελο που τα περιέχει. Αν η λήψη πρέπει να ξεκινήσει ξανά, κάντε επανέλεγχο: ό,τι υπάρχει στον δίσκο διατηρείται και τα υπόλοιπα λαμβάνονται ξανά.",
  "next.torrent.rechecking": "Επανέλεγχος",
  "next.torrent.move": "Μετακίνηση",
  "next.torrent.moved": "Μετακινήθηκε",
  "next.torrent.categoryChanged": "Η κατηγορία άλλαξε",
  "next.torrent.rename": "Μετονομασία",
  "next.torrent.renamed": "Μετονομάστηκε",
  "next.torrent.useOriginalName": "Χρήση αρχικού ονόματος",
  "next.torrent.originalName": "Αρχικό: {{name}}",
  "next.torrent.nameHelp":
    "Το όνομα με το οποίο εμφανίζεται το torrent. Δεν αλλάζει κανένα αρχείο ή φάκελος.",
  "next.torrent.folder": "Φάκελος",
  "next.torrent.folderHelp":
    "Ο φάκελος του torrent, που μετονομάζεται εκεί όπου βρίσκεται.",
  "next.torrent.folders": "Φάκελοι",
  "next.torrent.renameFolder": "Μετονομασία φακέλου",
  "next.torrent.renameFile": "Μετονομασία {{name}}",
  "next.torrent.renameFileTitle": "Μετονομασία αρχείου",
  "next.torrent.path": "Διαδρομή",
  "next.torrent.pathHelp":
    "Μέσα στον φάκελο του torrent, με τα τμήματά της χωρισμένα με /.",
  "next.torrent.originalPath": "Αρχική: {{path}}",
  "next.torrent.useOriginalPath": "Χρήση αρχικής διαδρομής",
  "next.torrent.noCategory": "Καμία",
  "next.torrent.dhtAnnounce": "Ανακοίνωση DHT",
  "next.torrent.peers": "Peer",
  "next.torrent.uploaded": "Απεστάλησαν",
  "next.torrent.route": "Διαδρομή",
  "next.torrent.transfer": "Μεταφορά",
  "next.torrent.information": "Πληροφορίες",
  "next.torrent.timeActive": "Χρόνος δραστηριότητας",
  "next.torrent.timeActiveSeeded":
    "{{active}} (seeding για {{seeded}}, εκτέλεση {{run}})",
  "next.torrent.eta": "Εκτιμώμενος χρόνος",
  "next.torrent.connections": "Συνδέσεις",
  "next.torrent.connectionsValue": "{{count}} (μέγ. {{max}})",
  "next.torrent.seeds": "Seed",
  "next.torrent.totalValue": "{{count}} ({{total}} συνολικά)",
  "next.torrent.downloadSpeed": "Ταχύτητα λήψης",
  "next.torrent.uploadSpeed": "Ταχύτητα αποστολής",
  "next.torrent.averageValue": "{{rate}} (μ.ό. {{average}})",
  "next.torrent.wasted": "Σπαταλήθηκαν",
  "next.torrent.shareRatio": "Αναλογία διαμοιρασμού",
  "next.torrent.reannounceIn": "Νέα ανακοίνωση σε",
  "next.torrent.lastSeenComplete": "Τελευταία φορά πλήρες",
  "next.torrent.pieces": "Κομμάτια",
  "next.torrent.piecesValue": "{{have}}/{{count}} × {{size}}",
  "next.torrent.createdBy": "Δημιουργήθηκε από",
  "next.torrent.addedOn": "Προστέθηκε",
  "next.torrent.completedOn": "Ολοκληρώθηκε",
  "next.torrent.createdOn": "Δημιουργήθηκε",
  "next.torrent.private": "Ιδιωτικό",
  "next.torrent.infoHashV1": "Info hash v1",
  "next.torrent.infoHashV2": "Info hash v2",
  "next.torrent.savePath": "Διαδρομή αποθήκευσης",
  "next.torrent.comment": "Σχόλιο",
  "next.torrent.overrideSeeding": "Παράκαμψη seeding",
  "next.torrent.useInherited": "Χρήση κληρονομημένων",
  "next.torrent.limits": "Όρια",
  "next.torrent.downloadLimit": "Όριο λήψης",
  "next.torrent.uploadLimit": "Όριο αποστολής",
  "next.torrent.seedingFromCategory": "Κατηγορία {{name}}",
  "next.torrent.seedingFromGlobal": "Καθολικό",
  "next.torrent.seedingFromTorrent": "Παράκαμψη",
  "next.torrent.seedingFromTrackerRule": "Κανόνας tracker {{name}}",
  "next.torrent.trackers": "Tracker",
  "next.torrent.trackerCount.one": "{{count}} tracker",
  "next.torrent.trackerCount.other": "{{count}} tracker",
  "next.torrent.tracker.NOT_CONTACTED": "Χωρίς επικοινωνία",
  "next.torrent.tracker.UPDATING": "Ενημέρωση",
  "next.torrent.tracker.WORKING": "Λειτουργεί",
  "next.torrent.tracker.NOT_WORKING": "Δεν λειτουργεί",
  "next.torrent.tracker.DISABLED": "Απενεργοποιημένος",
  "next.torrent.tracker.TRACKER_ERROR": "Σφάλμα tracker",
  "next.torrent.tracker.UNREACHABLE": "Μη προσβάσιμος",
  "next.torrent.tracker.UNSUPPORTED": "Δεν υποστηρίζεται",
  "next.torrent.trackerI2pCause.trackerUnreached":
    "Ο tracker δεν προσεγγίστηκε στο I2P",
  "next.torrent.trackerI2pCause.trackerIncompatible":
    "Το lease set I2P του tracker δεν μπορεί να χρησιμοποιηθεί",
  "next.torrent.trackerI2pCause.noTunnels": "Καμία σήραγγα I2P",
  "next.torrent.trackerI2pCause.nameUnknown": "Άγνωστο όνομα I2P",
  "next.torrent.trackerI2pCause.nameInvalid": "Δεν είναι όνομα I2P",
  "next.torrent.trackerI2pCause.sessionStarting": "Η συνεδρία I2P ξεκινά",
  "next.torrent.trackerI2pCause.noSession": "Καμία συνεδρία I2P",
  "next.torrent.trackerI2pCause.routerStopped":
    "Ο δρομολογητής I2P δεν εκτελείται",
  "next.torrent.trackerI2pCause.routerFailed":
    "Ο δρομολογητής I2P απέτυχε να ξεκινήσει",
  "next.torrent.trackerI2pCause.routerNeedsSources":
    "Ο δρομολογητής I2P δεν έχει πηγές εκκίνησης",
  "next.torrent.trackerI2pCause.routerInvalidSources":
    "Μη έγκυρες πηγές εκκίνησης του δρομολογητή I2P",
  "next.torrent.trackerI2pCause.routerBootstrapFailed":
    "Η εκκίνηση του δρομολογητή I2P απέτυχε",
  "next.torrent.trackerI2pCause.routerUnreadableIdentity":
    "Η ταυτότητα του δρομολογητή I2P δεν διαβάζεται",
  "next.torrent.trackerI2pCause.routerNoTransport":
    "Ο δρομολογητής I2P δεν έχει μεταφορά",
  "next.torrent.trackerI2pCause.routerStorage":
    "Ο χώρος αποθήκευσης του δρομολογητή I2P δεν είναι διαθέσιμος",
  "next.torrent.trackerI2pCause.routerFull":
    "Ο δρομολογητής I2P είναι στο όριο",
  "next.torrent.trackerI2pCause.namesFull":
    "Ο πίνακας ονομάτων I2P είναι πλήρης",
  "next.torrent.trackerI2pCause.portInUse":
    "Η θύρα datagram I2P χρησιμοποιείται",
  "next.torrent.trackerI2pCause.sessionSettings":
    "Οι ρυθμίσεις συνεδρίας I2P δεν έγιναν δεκτές",
  "next.torrent.trackerI2pCause.randomUnavailable":
    "Η πηγή τυχαιότητας απέτυχε",
  "next.torrent.trackerI2pCause.udpUnsupported":
    "Το UDP δεν υποστηρίζεται σε αυτή τη διαδρομή I2P",
  "next.torrent.trackerI2pCause.httpsUnsupported":
    "Το HTTPS δεν υποστηρίζεται στο I2P",
  "next.torrent.trackerI2pCause.datagramTooLarge": "Πολύ μεγάλο datagram I2P",
  "next.torrent.trackerI2pCause.samUnreachable":
    "Η γέφυρα SAM δεν είναι προσβάσιμη",
  "next.torrent.trackerI2pCause.samError": "Σφάλμα γέφυρας SAM",
  "next.torrent.trackerSource.TORRENT": "Torrent",
  "next.torrent.trackerSource.OPERATOR": "Προστέθηκε",
  "next.torrent.addTrackers": "Προσθήκη tracker",
  "next.torrent.editTracker": "Επεξεργασία tracker",
  "next.torrent.trackerUrls": "URL tracker",
  "next.torrent.privateTrackerWarning":
    "Αυτό το torrent είναι ιδιωτικό. Προσθέστε μόνο URL που σας έδωσε ο tracker του.",
  "next.torrent.trackerUrl": "URL tracker",
  "next.torrent.trackerSource": "Πηγή",
  "next.torrent.trackerStatus": "Κατάσταση",
  "next.torrent.trackerInterval": "Διάστημα",
  "next.torrent.trackerLeeches": "Leech",
  "next.torrent.trackerMessage": "Μήνυμα",
  "next.torrent.reannounce": "Νέα ανακοίνωση",
  "next.torrent.peerCount.one": "{{count}} peer",
  "next.torrent.peerCount.other": "{{count}} peer",
  "next.torrent.ban": "Αποκλεισμός",
  "next.torrent.addPeers": "Προσθήκη peers",
  "next.torrent.peerAddresses": "Διευθύνσεις peers",
  "next.torrent.peerClient": "Πρόγραμμα-πελάτης",
  "next.torrent.peerConnection": "Σύνδεση",
  "next.torrent.priority.IGNORED": "Παράβλεψη",
  "next.torrent.priority.NORMAL": "Κανονική",
  "next.torrent.priority.HIGH": "Υψηλή",
  "next.torrent.priority.MAXIMUM": "Μέγιστη",
  "next.torrent.selectFiles": "Επιλογή όλων των αρχείων",
  "next.torrent.filePriority": "Προτεραιότητα αρχείου {{name}}",
  "next.torrent.sequential": "Διαδοχική λήψη",
  "next.torrent.firstLastPieceFirst": "Πρώτα το πρώτο και το τελευταίο κομμάτι",
  "next.torrent.unpacking": "Αποσυμπίεση",
  "next.torrent.unpackWhole": "Ολόκληρη",
  "next.torrent.unpackPart": "Εν μέρει",
  "next.torrent.unpackFailed": "Απέτυχε",
  "next.torrent.unpackRefused": "Απορρίφθηκε",
  "next.torrent.unpacked": "Αποσυμπιέστηκε",
  "next.addNzb.link": "Σύνδεσμος",
  "next.addNzb.paused": "Προσθήκη σε παύση",
  "next.addNzb.existingDir": "Συνέχιση από",
  "next.crossSeed.matchMode": "Αντιστοίχιση cross-seed",
  "next.crossSeed.match.STRICT": "Αυστηρή",
  "next.crossSeed.match.FLEXIBLE": "Ευέλικτη",
  "next.crossSeed.match.PARTIAL": "Μερική",
  "next.crossSeed.addAs": "Προσθήκη ως cross-seed",
  "next.crossSeed.source": "Cross-seed από",
  "next.crossSeed.origin": "Προέλευση",
  "next.crossSeed.linkKind": "Τύπος συνδέσμου",
  "next.crossSeed.link.CLONED": "Κλώνος",
  "next.crossSeed.link.HARD_LINKED": "Σκληρός σύνδεσμος",
  "next.crossSeed.link.COPIED": "Αντίγραφο",
  "next.crossSeed.link.IN_PLACE": "Επιτόπου",
  "next.crossSeed.count.one": "{{count}} cross-seed",
  "next.crossSeed.count.other": "{{count}} cross-seed",
  "next.crossSeed.state.FETCHING": "Λήψη",
  "next.crossSeed.state.FETCHED": "Λήφθηκε",
  "next.crossSeed.attempts": "Προσπάθειες",
  "next.crossSeed.route": "Αναζήτηση cross-seed",
  "next.crossSeed.search": "Αναζήτηση σε indexer",
  "next.crossSeed.indexers": "Indexer",
  "next.crossSeed.indexer": "Indexer",
  "next.crossSeed.announce": "Ανακοίνωση",
  "next.crossSeed.addIndexer": "Προσθήκη indexer",
  "next.crossSeed.removeIndexer": "Αφαίρεση indexer",
  "next.crossSeed.indexersEmpty": "Κανένας indexer.",
  "next.crossSeed.removeIndexerBody": "Όσα αναζητήθηκαν σε αυτόν ξεχνιούνται.",
  "next.crossSeed.lastSweep": "Τελευταία σάρωση",
  "next.crossSeed.snoozedUntil": "Σε παύση έως {{time}}",
  "next.crossSeed.clearKey": "Αφαίρεση αποθηκευμένου κλειδιού",
  "next.crossSeed.status.OK": "Απαντά",
  "next.crossSeed.status.KEY_SEALED": "Το αποθηκευμένο κλειδί δεν διαβάζεται",
  "next.crossSeed.status.RATE_LIMITED": "Πάρα πολλά αιτήματα",
  "next.crossSeed.status.ROUTES_CHANGING": "Οι διαδρομές αλλάζουν",
  "next.crossSeed.status.NAME_UNRESOLVED": "Το όνομα δεν επιλύθηκε",
  "next.crossSeed.status.ADDRESS_REFUSED": "Η διεύθυνση δεν επιτρέπεται",
  "next.crossSeed.status.TLS_FAILED": "Το TLS απέτυχε",
  "next.crossSeed.status.CONNECTION_FAILED": "Η σύνδεση απέτυχε",
  "next.crossSeed.status.BAD_URL": "Μη έγκυρο URL",
  "next.crossSeed.status.UNAUTHORIZED": "Το κλειδί API απορρίφθηκε",
  "next.crossSeed.status.TOO_LARGE": "Πολύ μεγάλη απάντηση",
  "next.crossSeed.status.NOT_TORZNAB": "Δεν είναι απάντηση Torznab",
  "next.crossSeed.status.REFUSED": "Απορρίφθηκε από τον indexer",
  "next.crossSeed.status.NO_SEARCH": "Δεν προσφέρει αναζήτηση",
  "next.crossSeed.empty": "Καμία δραστηριότητα cross-seed.",
  "next.crossSeed.decision.ADDED": "Προστέθηκε",
  "next.crossSeed.decision.ADDED_PARTLY": "Προστέθηκε, κατεβάζει τα υπόλοιπα",
  "next.crossSeed.decision.ADDED_WAITING": "Προστέθηκε, περιμένει συνέχιση",
  "next.crossSeed.decision.ALREADY_HELD": "Υπάρχει ήδη",
  "next.crossSeed.decision.NO_SIZE_ALIKE": "Κανένα torrent αυτού του μεγέθους",
  "next.crossSeed.decision.NOTHING_ALIKE": "Κανένα torrent με τέτοιο αρχείο",
  "next.crossSeed.decision.NO_MATCH": "Τα αρχεία δεν ταιριάζουν",
  "next.crossSeed.decision.TOO_MUCH_MISSING": "Λείπουν πάρα πολλά",
  "next.crossSeed.decision.NOT_PROVEN": "Τα αρχεία δεν αποδείχθηκαν ίδια",
  "next.crossSeed.decision.NOT_PLACED": "Αδυναμία σύνδεσης αρχείων",
  "next.crossSeed.decision.SHARED_PIECE":
    "Ένα αρχείο που λείπει μοιράζεται κομμάτι με συνδεδεμένο αρχείο",
  "next.crossSeed.decision.NOT_ADMITTED": "Δεν επιτρέπεται",
  "next.crossSeed.decision.PATH_TAKEN": "Δύο αρχεία έχουν την ίδια διαδρομή",
  "next.crossSeed.decision.EXPIRED": "Δεν κρίθηκε εγκαίρως",
  "next.crossSeed.decision.FETCH_FAILED": "Αδυναμία λήψης",
  "next.crossSeed.decision.NOT_A_TORRENT": "Δεν είναι αρχείο torrent",
  "next.crossSeed.decision.TOO_LARGE": "Πολύ μεγάλο αρχείο torrent",
  "next.crossSeed.decision.NO_SIZE": "Δεν δόθηκε μέγεθος",
  "next.crossSeed.torrentsOff": "Τα torrent είναι ανενεργά",
  "next.crossSeed.added": "Προστέθηκε ως cross-seed του #{{id}}",
  "next.crossSeed.downloads": "Απομένουν {{size}}, λήψη μετά τον έλεγχο",
  "next.crossSeed.waits": "Απομένουν {{size}}, συνεχίστε το για λήψη",
  "next.crossSeed.trackersAdded.one":
    "{{count}} tracker προστέθηκε στο #{{id}}",
  "next.crossSeed.trackersAdded.other":
    "{{count}} tracker προστέθηκαν στο #{{id}}",
  "next.crossSeed.trackersLeftOut":
    "Tracker άλλου δικτύου που παραλείφθηκαν στο #{{id}}: {{count}}",
  "next.crossSeed.notAllSeen": "Δεν ελέγχθηκαν ακόμη όλα τα torrent",
  "next.crossSeed.reason.FILES_BEING_INDEXED":
    "Τα αρχεία ευρετηριάζονται ακόμη",
  "next.crossSeed.reason.TORRENT_UNREAD": "Αδυναμία ανάγνωσης ενός torrent",
  "next.crossSeed.reason.EXECUTABLE_FILE": "Περιέχει μη αποδεκτό τύπο αρχείου",
  "next.crossSeed.reason.UNNAMED": "Δεν έχει όνομα",
  "next.crossSeed.reason.BEING_REMOVED": "Αφαιρείται ακόμη",
  "next.crossSeed.reason.FILES_BEING_REMOVED": "Τα αρχεία του αφαιρούνται",
  "next.crossSeed.reason.HELD_BY_OTHER_HASH": "Υπάρχει με το άλλο του hash",
  "next.crossSeed.reason.NO_NETWORK": "Καμία διαδρομή δικτύου",
  "next.crossSeed.reason.FOLDER_NOT_ALLOWED": "Ο φάκελος δεν επιτρέπεται",
  "next.crossSeed.reason.FILE_UNMATCHED": "Ένα αρχείο δεν έχει αντίστοιχο",
  "next.crossSeed.reason.SAME_TORRENT": "Το ίδιο torrent",
  "next.crossSeed.reason.NO_FILES": "Κανένα αρχείο για αντιστοίχιση",
  "next.crossSeed.reason.NOTHING_PAIRED": "Κανένα αρχείο δεν έχει αντίστοιχο",
  "next.crossSeed.reason.SOURCE_UNCHECKED": "Η πηγή χρειάζεται επανέλεγχο",
  "next.crossSeed.reason.SOURCE_INCOMPLETE": "Η πηγή δεν είναι πλήρης",
  "next.crossSeed.reason.SOURCE_NOT_RESTORED": "Η πηγή δεν έχει φορτωθεί ακόμη",
  "next.crossSeed.reason.PIECE_MISMATCH": "Ένα κομμάτι δεν ταιριάζει",
  "next.crossSeed.reason.FILE_HASH_MISMATCH": "Τα hash των αρχείων διαφέρουν",
  "next.crossSeed.reason.CANNOT_PROVE": "Τίποτα που να αποδεικνύει τα αρχεία",
  "next.crossSeed.reason.SOURCE_FILE_MISSING": "Λείπει το αρχείο πηγής",
  "next.crossSeed.reason.SOURCE_FILE_TRUNCATED": "Πολύ μικρό αρχείο πηγής",
  "next.crossSeed.reason.SOURCE_FILE_OUTSIDE":
    "Αρχείο πηγής εκτός του φακέλου του",
  "next.crossSeed.reason.SOURCE_FILES_CLOSED":
    "Τα αρχεία πηγής είναι προσωρινά κλειστά",
  "next.crossSeed.reason.READ_STOPPED": "Το Weaver τερματιζόταν",
  "next.crossSeed.reason.READ_FAILED": "Αδυναμία ανάγνωσης αρχείου πηγής",
  "next.crossSeed.reason.DESTINATION_EXISTS": "Ο φάκελος προορισμού υπάρχει",
  "next.crossSeed.reason.DESTINATION_UNREAD":
    "Άγνωστο σε ποιο torrent ανήκει ο φάκελος προορισμού",
  "next.crossSeed.reason.FOLDER_NOT_MADE": "Αδυναμία δημιουργίας φακέλου",
  "next.crossSeed.reason.LINKS_NOT_SUPPORTED": "Ο δίσκος δεν συνδέει αρχεία",
  "next.crossSeed.reason.SOURCE_FILE_CHANGED": "Το αρχείο πηγής άλλαξε",
  "next.crossSeed.reason.PATH_NOT_USABLE":
    "Μη χρησιμοποιήσιμη διαδρομή αρχείου",
  "next.crossSeed.reason.FILE_NOT_LINKED": "Αδυναμία σύνδεσης ενός αρχείου",
  "next.addNzb.chooseFile": "Επιλογή αρχείου",
  "next.addNzb.pasteLink": "Επικόλληση συνδέσμου",
  "next.networking.egress.quota": "Ποσόστωση",
  "next.networking.egress.enabled": "Ενεργή",
  "next.networking.egress.systemHelp":
    "Η έξοδος του συστήματος μένει πάντα ενεργή· είναι η δρομολόγηση του ίδιου του λειτουργικού συστήματος.",
  "next.networking.egress.nameRequired": "Δώστε όνομα στην έξοδο.",
  "next.networking.egress.interfaceRequired":
    "Επιλέξτε τη διεπαφή για δέσμευση.",
  "next.networking.egress.sourceRequired":
    "Εισαγάγετε τη διεύθυνση προέλευσης για δέσμευση.",
  "next.networking.egress.test": "Δοκιμή",
  "next.networking.testVia.title": "Δοκιμή μέσω",
  "next.networking.testVia.route": "Διαδρομή",
  "next.networking.testVia.destination": "Προορισμός",
  "next.networking.testVia.optional": "Προαιρετικό",
  "next.networking.testVia.host": "Κεντρικός υπολογιστής",
  "next.networking.testVia.port": "Θύρα",
  "next.networking.testVia.run": "Δοκιμή",
  "next.networking.testVia.running": "Δοκιμή…",
  "next.networking.testVia.paths": "Διαδρομές",
  "next.networking.testVia.passed": "Επιτυχία",
  "next.networking.testVia.failed": "Αποτυχία",
  "next.networking.testVia.failedAt": "Αποτυχία σε: {{name}}",
  "next.networking.testVia.source": "προέλευση {{address}}",
  "next.networking.testVia.resolvedLiteral": "διεύθυνση",
  "next.networking.testVia.resolvedSystem": "το σύστημα",
  "next.networking.testVia.resolvedProxy": "το proxy, {{name}}",
  "next.networking.testVia.resolvedServers": "DNS {{servers}} μέσω {{name}}",
  "next.networking.testVia.resolvedWeaver":
    "Weaver: DNS {{servers}} μέσω {{name}}",
  "next.networking.testVia.cached": "από την προσωρινή μνήμη",
  "next.networking.testVia.torrent": "Δοκιμή torrent",
  "next.networking.testVia.step.TORRENT": "Torrent",
  "next.networking.testVia.step.ANNOUNCE": "Ανακοίνωση",
  "next.networking.testVia.step.HANDSHAKE": "Χειραψία",
  "next.networking.testVia.step.PIECE": "Κομμάτι",
  "next.networking.testVia.step.INBOUND": "Εισερχόμενη",
  "next.networking.testVia.notReached": "Δεν προσεγγίστηκε",
  "next.networking.testVia.mappedPort": "Αντιστοιχισμένη θύρα {{port}}",
  "next.networking.pools.title": "Δεξαμενές proxy",
  "next.networking.pools.count.one": "{{count}} δεξαμενή",
  "next.networking.pools.count.other": "{{count}} δεξαμενές",
  "next.networking.pools.note.one":
    "Οι δεξαμενές βάζουν σε ανταγωνισμό proxy ενός τύπου και έπειτα προτιμούν τα μέλη με αποδεδειγμένη παράδοση. Το WireGuard επιτρέπει έως {{count}} σήραγγα σε όλες τις διαδρομές εξόδου, και αυτή δεσμεύει {{budget}} MiB.",
  "next.networking.pools.note.other":
    "Οι δεξαμενές βάζουν σε ανταγωνισμό proxy ενός τύπου και έπειτα προτιμούν τα μέλη με αποδεδειγμένη παράδοση. Το WireGuard επιτρέπει έως {{count}} σήραγγες σε όλες τις διαδρομές εξόδου, και καθεμία δεσμεύει {{budget}} MiB.",
  "next.networking.pools.name": "Όνομα",
  "next.networking.pools.type": "Τύπος proxy",
  "next.networking.pools.typeHelp":
    "Κάθε μέλος έχει αυτόν τον τύπο· η αλλαγή του αφαιρεί τα μέλη.",
  "next.networking.pools.members": "Μέλη",
  "next.networking.pools.noCandidates":
    "Δεν υπάρχουν ακόμα proxy τύπου {{kind}}.",
  "next.networking.pools.state": "Κατάσταση",
  "next.networking.pools.enabled": "Ενεργή",
  "next.networking.pools.empty":
    "Δεν υπάρχουν ακόμα δεξαμενές. Ένα μεμονωμένο proxy μπορεί επίσης να χρησιμοποιηθεί απευθείας σε μια διαδρομή.",
  "next.networking.pools.add": "Προσθήκη δεξαμενής",
  "next.networking.pools.save": "Αποθήκευση δεξαμενής",
  "next.networking.pools.section": "Δεξαμενή",
  "next.networking.pools.nameRequired": "Δώστε όνομα στη δεξαμενή.",
  "next.networking.pools.delete": "Διαγραφή δεξαμενής",
  "next.networking.pools.deleteBody":
    "Διαγραφή της δεξαμενής {{name}}; Πρέπει πρώτα να αφαιρεθεί από κάθε διαδρομή.",
  "next.networking.pools.test": "Δοκιμή δεξαμενής",
  "next.networking.pools.testVia": "Δοκιμή",
  "next.networking.routes.title": "Διαδρομές τελικών σημείων",
  "next.networking.routes.note":
    "κάθε διακομιστής και ροή έχει τη δική του διαδρομή",
  "next.networking.routes.consumer": "Τελικό σημείο",
  "next.networking.routes.type": "Τύπος",
  "next.networking.routes.typeHttp": "HTTP",
  "next.networking.routes.typeUsenet": "Usenet",
  "next.networking.routes.typePosting": "Δημοσίευση Usenet",
  "next.networking.routes.typeSmb": "SMB",
  "next.networking.routes.sameAsDownload": "Ίδια με τη λήψη",
  "next.networking.postingRoute": "{{name}} (δημοσίευση)",
  "next.networking.routes.typeTorrent": "Torrent",
  "next.networking.routes.live": "Ζωντανά",
  "next.networking.routes.empty":
    "Προσθέστε έναν διακομιστή ή μια ροή RSS πριν ορίσετε διαδρομή.",
  "next.networking.routes.rssFeed": "Ροή RSS",
  "next.networking.routes.editorTitle": "Διαδρομή για {{name}}",
  "next.networking.routes.save": "Αποθήκευση διαδρομής",
  "next.networking.route.intro":
    "Κατανομή έως {{count}} συνδέσεων σε ανεξάρτητες διαδρομές. Οι μεταφορές σε εξέλιξη ολοκληρώνονται εκεί όπου βρίσκονται όταν αλλάζουν τα βάρη.",
  "next.networking.route.distribution": "Κατανομή βαρών σκελών",
  "next.networking.route.legWeight": "Βάρος σκέλους {{position}}",
  "next.networking.route.preview":
    "Μόνο προεπισκόπηση: {{assigned}} ανατεθειμένες, {{parked}} σε στάθμευση. Η διαδρομή σε λειτουργία δεν αλλάζει.",
  "next.networking.route.leg": "Σκέλος {{position}}",
  "next.networking.route.live": "{{open}}/{{target}} συνδέσεις · {{source}}",
  "next.networking.route.noSource": "δεν υπάρχει ακόμα διεύθυνση προέλευσης",
  "next.networking.route.egress": "Έξοδος",
  "next.networking.route.weight": "Βάρος",
  "next.networking.route.path": "Διαδρομή",
  "next.networking.route.direct": "Απευθείας",
  "next.networking.route.ladder": "Κλίμακα proxy",
  "next.networking.route.rung": "Βαθμίδα {{position}}",
  "next.networking.route.rungType":
    "Τύπος βαθμίδας {{rung}} του σκέλους {{leg}}",
  "next.networking.route.rungTarget": "Σκέλος {{leg}}, βαθμίδα {{rung}}",
  "next.networking.route.proxy": "Proxy",
  "next.networking.route.pool": "Δεξαμενή",
  "next.networking.route.chain": "Αλυσίδα",
  "next.networking.route.hop": "Κόμβος αλυσίδας {{position}}",
  "next.networking.route.hopRequired": "* Υποχρεωτικό",
  "next.networking.route.hopOptional": "Προαιρετικό",
  "next.networking.route.noHop": "Κανένας",
  "next.networking.route.rungUp": "Μετακίνηση βαθμίδας πάνω",
  "next.networking.route.rungDown": "Μετακίνηση βαθμίδας κάτω",
  "next.networking.route.removeRung": "Αφαίρεση βαθμίδας",
  "next.networking.route.noRungs":
    "Προσθέστε μια βαθμίδα για να επιλέξετε τα proxy από τα οποία περνά αυτό το σκέλος.",
  "next.networking.route.addRung": "Προσθήκη βαθμίδας",
  "next.networking.route.directFallback":
    "Να επιτρέπεται απευθείας εναλλακτική σε αυτή την έξοδο",
  "next.networking.route.target": "Στόχος: {{count}} συνδέσεις",
  "next.networking.route.simulateDown": "Προσομοίωση σκέλους εκτός λειτουργίας",
  "next.networking.route.legUp": "Μετακίνηση πάνω",
  "next.networking.route.legDown": "Μετακίνηση κάτω",
  "next.networking.route.removeLeg": "Αφαίρεση σκέλους",
  "next.networking.route.addLeg": "Προσθήκη σκέλους",
  "next.networking.route.failover": "Όταν ένα σκέλος τεθεί εκτός λειτουργίας",
  "next.networking.route.redistribute": "Ανακατανομή",
  "next.networking.route.hold": "Διατήρηση του μεριδίου του",
  "next.networking.speed.title": "Δοκιμή ταχύτητας",
  "next.networking.speed.routeBlock": "Διαδρομή",
  "next.networking.speed.route": "Διαδρομή",
  "next.networking.speed.test": "Δοκιμή",
  "next.networking.speed.bandwidth": "Εύρος ζώνης",
  "next.networking.speed.usenet": "Usenet",
  "next.networking.speed.torrent": "Torrent",
  "next.networking.speed.provider": "Πάροχος",
  "next.networking.speed.customUrl": "Προσαρμοσμένο URL",
  "next.networking.speed.server": "Διακομιστής",
  "next.networking.speed.nearestServer": "Πλησιέστερος",
  "next.networking.speed.url": "URL",
  "next.networking.speed.nzb": "NZB",
  "next.networking.speed.nzbUrl": "URL NZB",
  "next.networking.speed.file": "Αρχείο",
  "next.networking.speed.nzbFile": "Αρχείο NZB",
  "next.networking.speed.chooseFile": "Επιλογή αρχείου",
  "next.networking.speed.connections": "Συνδέσεις",
  "next.networking.speed.maxDuration": "Μέγιστη διάρκεια",
  "next.networking.speed.sab.MB_100": "100 MB",
  "next.networking.speed.sab.GB_1": "1 GB",
  "next.networking.speed.sab.GB_10": "10 GB",
  "next.networking.speed.run": "Εκτέλεση",
  "next.networking.speed.pauseTitle": "Παύση λήψεων;",
  "next.networking.speed.pauseBody":
    "Οι λήψεις τίθενται σε παύση όσο εκτελείται η δοκιμή και συνεχίζονται όταν τελειώσει.",
  "next.networking.speed.pauseConfirm": "Παύση και εκτέλεση",
  "next.networking.speed.cancel": "Ακύρωση δοκιμής",
  "next.networking.speed.upSwitch": "Σε λειτουργία",
  "next.networking.speed.downSwitch": "Εκτός λειτουργίας",
  "next.networking.speed.usenetNeedsServer":
    "Μια ροή δεν έχει διακομιστή Usenet για δοκιμή.",
  "next.networking.speed.torrentNeedsTorrentRoute":
    "Μια δοκιμή torrent χρειάζεται διαδρομή torrent.",
  "next.networking.speed.customUrlInvalid": "Εισαγάγετε URL HTTPS.",
  "next.networking.speed.nzbUrlInvalid":
    "Εισαγάγετε το URL http ή https του NZB.",
  "next.networking.speed.nzbFileMissing": "Επιλέξτε ένα αρχείο .nzb.",
  "next.networking.speed.phase.pausing": "Παύση λήψεων",
  "next.networking.speed.phase.draining": "Εκκένωση {{count}}",
  "next.networking.speed.phase.measuring": "Μέτρηση",
  "next.networking.speed.phase.preparing": "Προετοιμασία",
  "next.networking.speed.phase.leasing": "Δανεισμός συνδέσεων",
  "next.networking.speed.phase.releasing": "Αποδέσμευση",
  "next.networking.speed.phase.uploading": "Αποστολή",
  "next.networking.speed.direct": "Απευθείας",
  "next.networking.speed.progress": "Πρόοδος",
  "next.networking.speed.gate": "Φάση",
  "next.networking.speed.speed": "Ταχύτητα",
  "next.networking.speed.decode": "Αποκωδικοποίηση",
  "next.networking.speed.legRate": "Σκέλος {{position}}",
  "next.networking.speed.result": "Αποτέλεσμα",
  "next.networking.speed.average": "Μέσος όρος",
  "next.networking.speed.peak": "Μέγιστο",
  "next.networking.speed.downloaded": "Λήφθηκαν",
  "next.networking.speed.decoded": "Αποκωδικοποιήθηκαν",
  "next.networking.speed.upload": "Αποστολή",
  "next.networking.speed.uploadPeers": "Αποστολή σε peer, τουλάχιστον",
  "next.networking.speed.uploadOutcome.UNAVAILABLE":
    "Χωρίς αποστολή: {{provider}}",
  "next.networking.speed.uploadOutcome.NO_DEMAND": "Χωρίς ζήτηση",
  "next.networking.speed.uploadOutcome.FAILED": "Απέτυχε",
  "next.networking.speed.uploadOutcome.MEASURED": "Μετρήθηκε",
  "next.networking.speed.status.RUNNING": "Εκτελείται",
  "next.networking.speed.status.COMPLETED": "Ολοκληρώθηκε",
  "next.networking.speed.status.CANCELLED": "Ακυρώθηκε",
  "next.networking.speed.status.FAILED": "Απέτυχε",
  "next.networking.speed.failure.RATE_LIMITED":
    "Ο πάροχος περιορίζει αυτή τη στιγμή τον ρυθμό για τη διεύθυνση IP σας· επιλέξτε άλλον πάροχο.",
  "next.networking.speed.failure.HTTP_STATUS":
    "Ο πάροχος απάντησε HTTP {{status}}.",
  "next.networking.speed.failure.TLS_VERIFICATION":
    "Η επαλήθευση TLS για τον κεντρικό υπολογιστή {{host}} απέτυχε.",
  "next.networking.speed.failure.UNRESOLVED":
    "Δεν ήταν δυνατή η επίλυση του ονόματος {{host}}.",
  "next.networking.speed.failure.ADDRESS_NOT_ALLOWED":
    "Το όνομα {{host}} επιλύεται σε διεύθυνση που δεν επιτρέπεται.",
  "next.networking.speed.failure.EGRESS_QUOTA_USED":
    "Η διεπαφή εξόδου έχει εξαντλήσει την ποσόστωση λήψης της.",
  "next.networking.speed.failure.NO_LEG_UP":
    "Κανένα σκέλος δεν είναι σε λειτουργία.",
  "next.networking.speed.failure.LEASE_REFUSED":
    "Δεν είναι δυνατός ο δανεισμός συνδέσεων από {{name}}: {{reason}}.",
  "next.networking.speed.failure.SERVER_LEFT_POOL":
    "Ο διακομιστής αποχώρησε από τη δεξαμενή συνδέσεων.",
  "next.networking.speed.failure.STOPPED": "Η δοκιμή ταχύτητας διακόπηκε.",
  "next.networking.speed.failure.STOPPED_UNEXPECTEDLY":
    "Η δοκιμή ταχύτητας σταμάτησε απροσδόκητα.",
  "next.networking.speed.failure.NO_BYTES": "Δεν λήφθηκαν byte.",
  "next.proxyFault.NAME_NOT_RESOLVED":
    "Το όνομα κεντρικού υπολογιστή δεν επιλύθηκε. Ελέγξτε την ορθογραφία του και τους διακομιστές DNS.",
  "next.proxyFault.CONNECTION_REFUSED":
    "Η σύνδεση απορρίφθηκε. Ελέγξτε τη θύρα και ότι το proxy εκτελείται.",
  "next.proxyFault.HOST_UNREACHABLE":
    "Ο κεντρικός υπολογιστής δεν είναι προσβάσιμος. Ελέγξτε τη διεύθυνση και τη διαδρομή δικτύου προς αυτόν.",
  "next.proxyFault.NETWORK_UNREACHABLE":
    "Το δίκτυο δεν είναι προσβάσιμο. Ελέγξτε τη σύνδεση δικτύου αυτού του μηχανήματος.",
  "next.proxyFault.NO_ROUTE_VIA":
    "Δεν υπάρχει διαδρομή μέσω {{via}}. Ελέγξτε τη σύνδεση δικτύου αυτής της διεπαφής.",
  "next.proxyFault.CONNECTION_CLOSED":
    "Η σύνδεση έκλεισε πριν απαντήσει το proxy. Ελέγξτε τον τύπο του proxy και τη θύρα.",
  "next.proxyFault.TIMED_OUT":
    "Καμία απάντηση μέσα σε {{seconds}} δευτερόλεπτα. Ελέγξτε τη διεύθυνση, τη θύρα και τυχόν τείχος προστασίας.",
  "next.proxyFault.UDP_TIMED_OUT":
    "Καμία απάντηση μέσω UDP μέσα σε {{seconds}} δευτερόλεπτα. Ελέγξτε τη διεύθυνση, τη θύρα και ότι το τείχος προστασίας επιτρέπει το UDP.",
  "next.proxyFault.EGRESS_UNUSABLE":
    "Η διεπαφή εξόδου δεν ήταν δυνατό να χρησιμοποιηθεί. Ελέγξτε ότι είναι ενεργή και έχει διεύθυνση.",
  "next.proxyFault.NOT_A_PROXY":
    "Ο διακομιστής δεν απάντησε με το πρωτόκολλο proxy {{protocol}}. Ελέγξτε τον τύπο του proxy και τη θύρα.",
  "next.proxyFault.AUTH_REQUIRED":
    "Το proxy απαιτεί όνομα χρήστη και κωδικό πρόσβασης.",
  "next.proxyFault.AUTH_UNSUPPORTED":
    "Το proxy δεν δέχεται όνομα χρήστη και κωδικό πρόσβασης. Αφαιρέστε τα.",
  "next.proxyFault.CREDENTIALS_REJECTED":
    "Το proxy απέρριψε το όνομα χρήστη ή τον κωδικό πρόσβασης.",
  "next.proxyFault.CREDENTIALS_INVALID":
    "Το SOCKS5 χρειάζεται όνομα χρήστη 1 έως 255 byte και κωδικό πρόσβασης έως 255 byte.",
  "next.proxyFault.CLOSED_DURING_SIGN_IN":
    "Το proxy έκλεισε τη σύνδεση κατά τη σύνδεση χρήστη. Ελέγξτε το όνομα χρήστη και τον κωδικό πρόσβασης.",
  "next.proxyFault.CONNECT_REFUSED":
    "Το proxy απέρριψε τη σύνδεση με HTTP {{status}}.",
  "next.proxyFault.DESTINATION_REFUSED":
    "Ο προορισμός {{target}} απέρριψε τη σύνδεση.",
  "next.proxyFault.DESTINATION_UNREACHABLE":
    "Ο προορισμός {{target}} δεν ήταν προσβάσιμος ({{reply}}).",
  "next.proxyFault.DESTINATION_TIMED_OUT":
    "Ο προορισμός {{target}} δεν απάντησε εγκαίρως.",
  "next.proxyFault.DESTINATION_FORBIDDEN":
    "Οι κανόνες του proxy δεν επιτρέπουν συνδέσεις προς {{target}}.",
  "next.proxyFault.SSH_KEY_MISSING":
    "Το SSH χρειάζεται ιδιωτικό κλειδί Ed25519 ή ML-DSA.",
  "next.proxyFault.SSH_KEY_PASSPHRASE":
    "Το ιδιωτικό κλειδί προστατεύεται με φράση πρόσβασης. Εισαγάγετε τη φράση πρόσβασης.",
  "next.proxyFault.SSH_KEY_NOT_ED25519":
    "Το ιδιωτικό κλειδί δεν είναι Ed25519 ή ML-DSA. Δημιουργήστε ένα με ssh-keygen -t mldsa44-ed25519 (OpenSSH 10.6 ή νεότερο) ή ssh-keygen -t ed25519.",
  "next.proxyFault.SSH_KEY_UNREADABLE":
    "Δεν ήταν δυνατή η ανάγνωση του ιδιωτικού κλειδιού. Επικολλήστε ολόκληρο το κλειδί, μαζί με τις γραμμές BEGIN και END.",
  "next.proxyFault.SSH_HOST_KEY_CHANGED":
    "Το κλειδί κεντρικού υπολογιστή του διακομιστή άλλαξε. Επαληθεύστε τον διακομιστή και έπειτα διαγράψτε το παλιό κλειδί κεντρικού υπολογιστή.",
  "next.proxyFault.SSH_KEY_REJECTED":
    "Ο διακομιστής δεν δέχτηκε το ιδιωτικό κλειδί για τον χρήστη {{username}}. Ελέγξτε το authorized_keys του.",
  "next.proxyFault.SSH_HANDSHAKE_FAILED": "Η χειραψία SSH απέτυχε: {{detail}}",
  "next.proxyFault.SSH_FORWARDING_REFUSED":
    "Ο διακομιστής SSH αρνήθηκε την προώθηση προς {{target}}. Επιτρέψτε την προώθηση TCP για αυτόν τον χρήστη.",
  "next.proxyFault.WIREGUARD_KEY_INVALID":
    "Ένα κλειδί WireGuard δεν είναι έγκυρο. Επικολλήστε κάθε κλειδί ακριβώς όπως το εμφανίζει το wg.",
  "next.proxyFault.WIREGUARD_PEER_IS_SELF":
    "Το δημόσιο κλειδί του peer είναι το κλειδί αυτής της ίδιας της σήραγγας. Χρησιμοποιήστε το δημόσιο κλειδί του διακομιστή.",
  "next.proxyFault.WIREGUARD_NO_DNS":
    "Η σήραγγα δεν έχει διακομιστή DNS. Προσθέστε τη γραμμή DNS από τη διαμόρφωσή της ή χρησιμοποιήστε διευθύνσεις IP.",
  "next.proxyFault.WIREGUARD_NO_HANDSHAKE":
    "Καμία χειραψία μέσα σε {{seconds}} δευτερόλεπτα. Ελέγξτε το τελικό σημείο και ότι η λίστα peer του διακομιστή περιέχει το δημόσιο κλειδί {{publicKey}}.",
  "next.proxyFault.WIREGUARD_FAILED":
    "Δεν ήταν δυνατή η εκκίνηση της σήραγγας WireGuard: {{detail}}",
  "next.proxyFault.HTTP3_TLS":
    "Το TLS με το proxy απέτυχε. Ελέγξτε το όνομα κεντρικού υπολογιστή και το πιστοποιητικό του proxy.",
  "next.proxyFault.HTTP3_HANDSHAKE_FAILED":
    "Η χειραψία QUIC απέτυχε. Ελέγξτε τη θύρα και ότι το proxy εξυπηρετεί HTTP/3.",
  "next.proxyFault.HTTP3_FAILED": "Το HTTP/3 προς το proxy απέτυχε: {{detail}}",
  "next.proxyFault.I2P_BRIDGE_UNREACHABLE":
    "Η γέφυρα SAM του δρομολογητή I2P δεν είναι προσβάσιμη.",
  "next.proxyFault.I2P_SESSION_CREATING":
    "Ο δρομολογητής I2P δημιουργεί ακόμη τις σήραγγες της συνεδρίας.",
  "next.proxyFault.I2P_SESSION_FAILED":
    "Η γέφυρα SAM του δρομολογητή I2P απέρριψε ή τερμάτισε τη συνεδρία.",
  "next.proxyFault.I2P_BUILTIN_UNAVAILABLE":
    "Ο ενσωματωμένος δρομολογητής I2P δεν είναι διαθέσιμος σε αυτή τη διαδρομή.",
  "next.proxyFault.PROXY_UNAVAILABLE":
    "Το proxy είναι απενεργοποιημένο ή δεν ήταν δυνατό να ρυθμιστεί.",
  "next.proxyFault.STREAM_FAILED":
    "Η σύνδεση μέσω του proxy απέτυχε αφού άνοιξε.",
  "next.proxyFault.TEST_NEEDS_DNS":
    "Η δοκιμή ενός proxy HTTP/3 χρειάζεται κεντρικό υπολογιστή και θύρα, ή διακομιστές DNS με τους οποίους γίνεται η επίλυση.",
  "next.proxyTest.CONNECTED": "Συνδέθηκε.",
  "next.proxyTest.FORWARDED": "Συνδέθηκε και προωθήθηκε μέσω του proxy.",
  "next.proxyTest.REACHABLE":
    "Προσβάσιμο. Δώστε κεντρικό υπολογιστή και θύρα για έλεγχο της προώθησης.",
  "next.lookupError.NO_SUCH_NAME": "δεν υπάρχει τέτοιο όνομα",
  "next.lookupError.NO_ADDRESS": "καμία διεύθυνση",
  "next.lookupError.TIMED_OUT": "λήξη χρονικού ορίου",
  "next.lookupError.SERVER_FAILURE": "αποτυχία διακομιστή",
  "next.lookupError.NO_REPLY": "καμία απάντηση",
  "next.lookupError.OTHER": "η αναζήτηση απέτυχε",
  "next.lookupError.TLS_FAILED":
    "η ασφαλής σύνδεση με τον διακομιστή DNS απέτυχε",
  "next.lookupError.BOGUS": "οι υπογραφές δεν επαληθεύτηκαν",
  "next.lookupError.DNSSEC_UNAVAILABLE":
    "δεν υπάρχουν εγγραφές DNSSEC για έλεγχο",
  "next.dnsWire.PLAIN": "Μη κρυπτογραφημένο",
  "next.dnsWire.TLS": "DNS over TLS",
  "next.dnsWire.HTTPS": "DNS over HTTPS",
  "next.lookupTrust.AS_SENT": "Όπως στάλθηκε",
  "next.lookupTrust.VALIDATED": "Επικυρωμένο",
  "next.lookupTrust.UNSIGNED": "Χωρίς υπογραφή",
  "next.lookupTrust.BOGUS": "Απέτυχε στον έλεγχο",
  "next.networking.speed.runs": "Εκτελέσεις",
  "next.networking.speed.runsEmpty": "Δεν υπάρχουν ακόμα εκτελέσεις.",
  "next.networking.speed.started": "Έναρξη",
  "next.networking.speed.kind": "Είδος",
  "next.networking.speed.down": "Εκτός",
  "next.networking.speed.width": "Συνδ.",
  "next.networking.speed.statusColumn": "Κατάσταση",
  "next.networking.speed.kindUsenet": "Usenet · {{size}}",
  "next.networking.speed.kindTorrent": "Torrent · {{seconds}} s",
  "next.networking.speed.downLeg": "σκέλος {{position}}",
  "next.networking.speed.downRung": "σκέλος {{leg}}, βαθμίδα {{rung}}",
  "next.networking.speed.compareRun": "Σύγκριση εκτέλεσης {{id}}",
  "next.networking.speed.versus": "έναντι",
  "next.networking.speed.compare": "Σύγκριση",
  "next.networking.speed.pickResult": "Επιλέξτε ένα αποτέλεσμα από πάνω",
  "next.networking.speed.stopComparing": "Διακοπή",
  "next.networking.speed.runAgain": "Νέα εκτέλεση",
  "next.networking.speed.legs": "Σκέλη",
  "next.networking.speed.leg": "Σκέλος",
  "next.networking.speed.source": "Προέλευση",
  "next.networking.speed.connectionsTable": "Συνδέσεις",
  "next.networking.speed.path": "Διαδρομή",
  "next.networking.speed.connect": "Σύνδεση",
  "next.networking.speed.error": "Σφάλμα",
  "next.networking.speed.articles": "Άρθρα",
  "next.networking.speed.requested": "Ζητήθηκαν",
  "next.networking.speed.delivered": "Παραδόθηκαν",
  "next.networking.speed.missing": "Λείπουν",
  "next.networking.speed.failed": "Απέτυχαν",
  "next.networking.speed.declared": "Δηλωμένα",
  "next.networking.speed.transport": "Μεταφορά",
  "next.networking.speed.plaintext": "Χωρίς κρυπτογράφηση",
  "next.networking.speed.pipelining": "Pipelining",
  "next.networking.speed.chart": "Byte ανά δευτερόλεπτο",
  // Monitoring dashboards
  "next.monitoring.dash.overview": "Επισκόπηση",
  "next.monitoring.dash.providers": "Πάροχοι",
  "next.monitoring.dash.integrity": "Ακεραιότητα",
  "next.monitoring.dash.torrents": "Torrent",
  "next.monitoring.dash.engine": "Ροή επεξεργασίας Usenet",
  "next.overview.speed": "Ταχύτητα",
  "next.overview.limit": "όριο {{rate}}",
  "next.overview.queue": "Ουρά",
  "next.overview.jobs.one": "{{count}} εργασία · απομένουν {{size}}",
  "next.overview.jobs.other": "{{count}} εργασίες · απομένουν {{size}}",
  "next.overview.queueEmpty": "η ουρά είναι κενή",
  "next.overview.finishedToday": "Ολοκληρώθηκαν σήμερα",
  "next.overview.finished":
    "{{complete}} πλήρεις · {{partial}} μερικές · {{failed}} αποτυχημένες",
  "next.overview.dataToday": "Δεδομένα σήμερα",
  "next.overview.dataPeriods":
    "εβδομάδα {{week}} · μήνας {{month}} · σύνολο {{all}}",
  "next.overview.last30": "Τελευταίες 30 ημέρες",
  "next.overview.minuteAgo": "πριν από 1 λεπτό",
  "next.overview.speedTrail": "Ταχύτητα λήψης το τελευταίο λεπτό",
  "next.overview.allUp": "όλοι σε λειτουργία",
  "next.overview.downloads": "Λήψεις",
  "next.overview.running": "Σε εκτέλεση",
  "next.overview.untilResumed": "μέχρι τη συνέχιση",
  "next.usage.range": "Εύρος",
  "next.usage.period.today": "Σήμερα",
  "next.usage.period.week": "Εβδομάδα",
  "next.usage.period.month": "Μήνας",
  "next.usage.period.year": "Έτος",
  "next.usage.period.all": "Όλα",
  "next.usage.period.custom": "Προσαρμοσμένο",
  "next.usage.from": "Από",
  "next.usage.to": "Έως",
  "next.usage.allTime": "Συνολικά",
  "next.usage.inRange": "Στο εύρος",
  "next.providers.server": "Διακομιστής",
  "next.providers.found": "Βρέθηκαν",
  "next.providers.inUse": "Σε χρήση",
  "next.providers.state": "Κατάσταση",
  "next.providers.down": "Εκτός λειτουργίας",
  "next.providers.since": "από {{time}}",
  "next.providers.speed": "Μέση ταχύτητα ανά ημέρα",
  "next.providers.removed": "αφαιρεμένος διακομιστής {{id}}",
  "next.integrity.repaired": "Επιδιορθώθηκαν",
  "next.integrity.ofJobs":
    "{{repaired}} από {{finished}} ολοκληρωμένες εργασίες",
  "next.integrity.recovery": "Λήφθηκαν δεδομένα ανάκτησης",
  "next.integrity.recoveryOf": "{{fetched}} από {{available}} δημοσιευμένα",
  "next.integrity.failed": "Απέτυχαν",
  "next.integrity.repairsPerDay": "Επιδιορθώσεις ανά ημέρα",
  "next.integrity.noRepairs": "Καμία επιδιόρθωση",
  "next.integrity.noRepairsBody":
    "Οι εργασίες που χρειάστηκαν επιδιόρθωση εμφανίζονται εδώ.",
  "next.integrity.causes": "Αποτυχίες ανά αιτία",
  "next.integrity.noFailures": "Καμία αποτυχία",
  "next.integrity.noFailuresBody":
    "Οι αποτυχημένες εργασίες εμφανίζονται εδώ ανά αιτία.",
  "next.integrity.cause.repair": "Η επιδιόρθωση απέτυχε",
  "next.integrity.cause.password": "Λάθος κωδικός ή δεν δόθηκε κωδικός",
  "next.integrity.cause.disk_full": "Ο δίσκος είναι γεμάτος",
  "next.integrity.cause.unpack": "Η αποσυμπίεση απέτυχε",
  "next.integrity.cause.move": "Η μετακίνηση απέτυχε",
  "next.integrity.cause.health": "Λείπουν πάρα πολλά άρθρα",
  "next.integrity.cause.duplicate": "Διπλότυπο",
  "next.integrity.cause.other": "Άλλο",
  "next.integrity.stages": "Χρόνοι σταδίων",
  "next.integrity.noStages": "Δεν υπάρχουν χρόνοι σταδίων",
  "next.integrity.noStagesBody":
    "Ο χρόνος κάθε σταδίου εμφανίζεται εδώ μόλις εκτελεστεί μια εργασία.",
  "next.integrity.stage": "Στάδιο",
  "next.integrity.runs": "Εκτελέσεις",
  "next.integrity.average": "Μέσος όρος",
  "next.integrity.total": "Σύνολο",
  "next.integrity.stage.download": "Λήψη",
  "next.integrity.stage.verify": "Επαλήθευση",
  "next.integrity.stage.repair": "Επιδιόρθωση",
  "next.integrity.stage.extract": "Αποσυμπίεση",
  "next.integrity.stage.move": "Μετακίνηση",
  "next.integrity.stage.post_process": "Σενάρια",
  "next.torrentDash.ratio": "Αναλογία",
  "next.torrentDash.upDown": "{{up}} απεστάλησαν · {{down}} λήφθηκαν",
  "next.torrentDash.seedTime": "Χρόνος seeding",
  "next.torrentDash.allTime": "{{time}} συνολικά",
  "next.torrentDash.peers": "Peer τώρα",
  "next.torrentDash.peersNote": "Seed: {{seeds}} · Torrent: {{torrents}}",
  "next.torrentDash.perDay": "Ανά ημέρα",
  "next.torrentDash.trackers": "Tracker",
  "next.torrentDash.trackersNote":
    "Ένα torrent μετριέται στον κανόνα tracker του ή, αν δεν έχει, σε κάθε tracker που αναφέρει",
  "next.torrentDash.tracker": "Tracker",
  "next.torrentDash.downloaded": "Λήφθηκαν",
  "next.torrentDash.uploaded": "Απεστάλησαν",
  "next.torrentDash.noTracker": "Χωρίς tracker",
  "next.torrentDash.none": "Δεν υπάρχουν torrent",
  "next.torrentDash.noneBody":
    "Η αναλογία, ο χρόνος seeding και οι tracker εμφανίζονται εδώ μόλις προστεθεί ένα torrent.",
  "next.completed.since": "Από {{time}}",
  "next.completed.showAll": "Εμφάνιση όλων",
  // VPN provider accounts
  "next.vpn.account": "Λογαριασμός",
  "next.vpn.accounts": "Λογαριασμοί παρόχων",
  "next.vpn.accountsNote":
    "Συνδέστε έναν λογαριασμό παρόχου VPN για να δημιουργήσετε proxy WireGuard από τη λίστα διακομιστών του. Η λίστα ενός συνδεδεμένου λογαριασμού διαβάζεται ξανά μία φορά την ημέρα.",
  "next.vpn.any": "Οποιοδήποτε",
  "next.vpn.category": "Κατηγορία",
  "next.vpn.chooseAccount": "Επιλογή λογαριασμού",
  "next.vpn.chooseProvider": "Επιλογή παρόχου",
  "next.vpn.city": "Πόλη",
  "next.vpn.config": "Διαμόρφωση WireGuard",
  "next.vpn.chooseConfig": "Επιλογή αρχείου",
  "next.vpn.configHelp":
    "Επικολλήστε ή επιλέξτε ένα αρχείο .conf από τον πάροχο. Το ιδιωτικό κλειδί και οι ρυθμίσεις του εξυπηρετούν κάθε διακομιστή που επιλέγετε.",
  "next.vpn.configRequired": "Επικολλήστε τη διαμόρφωση WireGuard του παρόχου.",
  "next.vpn.country": "Χώρα",
  "next.vpn.create": "Δημιουργία proxy",
  "next.vpn.credentialsRequired":
    "Εισαγάγετε το email και τον κωδικό πρόσβασης του λογαριασμού.",
  "next.vpn.email": "Email",
  "next.vpn.empty": "Δεν έχει συνδεθεί κανένας λογαριασμός παρόχου.",
  "next.vpn.flagDedicated": "Αποκλειστική IP",
  "next.vpn.flagFree": "Δωρεάν",
  "next.vpn.flagOwned": "Ιδιόκτητος",
  "next.vpn.flagPortForward": "Προώθηση θύρας",
  "next.vpn.flagSecureCore": "Secure Core",
  "next.vpn.flagStream": "Streaming",
  "next.vpn.flagTor": "Tor",
  "next.vpn.fromAccount": "Από συνδεδεμένο λογαριασμό",
  "next.vpn.isp": "ISP",
  "next.vpn.label": "Όνομα",
  "next.vpn.labelHelp": "Από προεπιλογή, το όνομα του παρόχου.",
  "next.vpn.lastRefreshed": "Τελευταία ανανέωση",
  "next.vpn.link": "Σύνδεση λογαριασμού",
  "next.vpn.linkAction": "Σύνδεση",
  "next.vpn.linkFirst":
    "Για να δημιουργήσετε proxy από τους διακομιστές ενός παρόχου VPN, συνδέστε έναν λογαριασμό στους Λογαριασμούς παρόχων.",
  "next.vpn.linked": "Συνδεδεμένος",
  "next.vpn.name": "Όνομα ή όνομα κεντρικού υπολογιστή",
  "next.vpn.needsSignIn": "Απαιτείται σύνδεση",
  "next.vpn.needsSignInHelp":
    "Ο πάροχος απέρριψε τη συνεδρία. Η λίστα του σταματά να ανανεώνεται μέχρι να συνδεθείτε ξανά· τα proxy του συνεχίζουν να λειτουργούν.",
  "next.vpn.nextPage": "Επόμενη",
  "next.vpn.noServers": "Κανένας διακομιστής δεν ταιριάζει.",
  "next.vpn.notListed": "Ο διακομιστής δεν εμφανίζεται πλέον στη λίστα",
  "next.vpn.openVerification": "Άνοιγμα σελίδας επαλήθευσης",
  "next.vpn.origin": "Από λογαριασμό",
  "next.vpn.originValue": "{{account}} · {{server}}",
  "next.vpn.pageRange": "{{from}}–{{to}} από {{total}}",
  "next.vpn.password": "Κωδικός πρόσβασης",
  "next.vpn.previousPage": "Προηγούμενη",
  "next.vpn.provider": "Πάροχος",
  "next.vpn.providerRequired": "Επιλέξτε πάροχο.",
  "next.vpn.refresh": "Ανανέωση",
  "next.vpn.refreshed": "Η λίστα ανανεώθηκε.",
  "next.vpn.refreshedUpdated":
    "Η λίστα ανανεώθηκε. Ενημερωμένα proxy: {{count}}.",
  "next.vpn.region": "Περιοχή",
  "next.vpn.retry": "Δοκιμή ξανά",
  "next.vpn.selected": "Επιλεγμένοι: {{count}} από το πολύ {{max}}",
  "next.vpn.servers": "Διακομιστές",
  "next.vpn.signIn": "Σύνδεση",
  "next.vpn.signInAction": "Σύνδεση",
  "next.vpn.signInAgain": "Νέα σύνδεση",
  "next.vpn.signInNote":
    "Ο κωδικός πρόσβασης και οι κωδικοί επαλήθευσης στέλνονται στον πάροχο μία φορά και δεν αποθηκεύονται ποτέ.",
  "next.vpn.state": "Κατάσταση",
  "next.vpn.totp": "Κωδικός δύο παραγόντων",
  "next.vpn.totpNeeded":
    "Ο λογαριασμός έχει σύνδεση δύο παραγόντων. Εισαγάγετε τον εξαψήφιο κωδικό και δοκιμάστε ξανά.",
  "next.vpn.unlink": "Αποσύνδεση",
  "next.vpn.unlinkBody":
    "Ο λογαριασμός και η λίστα διακομιστών του αφαιρούνται. Τα proxy που δημιουργήθηκαν από τους διακομιστές του παραμένουν και δεν ενημερώνονται πλέον.",
  "next.vpn.verification": "Επαλήθευση",
  "next.vpn.verificationKind": "Μέθοδος επαλήθευσης",
  "next.vpn.verificationNeeded":
    "Ο πάροχος ζητά να αποδείξετε ότι είστε άνθρωπος. Ανοίξτε τη σελίδα επαλήθευσης, ολοκληρώστε την και δοκιμάστε ξανά.",
  "next.vpn.verificationToken": "Διακριτικό επαλήθευσης",
  "next.vpn.providerHelp.AIRVPN":
    "Δημιουργήστε μια διαμόρφωση WireGuard με το Config Generator στο Client Area του AirVPN.",
  "next.vpn.providerHelp.FASTESTVPN":
    "Χρησιμοποιήστε μια διαμόρφωση WireGuard από τον λογαριασμό σας στο FastestVPN.",
  "next.vpn.providerHelp.IVPN":
    "Δημιουργήστε μια διαμόρφωση WireGuard στη σελίδα του λογαριασμού σας στο IVPN.",
  "next.vpn.providerHelp.MULLVAD":
    "Δημιουργήστε μια διαμόρφωση WireGuard στη σελίδα του λογαριασμού σας στο Mullvad.",
  "next.vpn.providerHelp.NORDVPN":
    "Χρησιμοποιήστε μια διαμόρφωση NordLynx (WireGuard) με το ιδιωτικό σας κλειδί. Αν λείπει η διεύθυνση, συμπληρώνεται.",
  "next.vpn.providerHelp.PROTONVPN":
    "Δημιουργήστε μια διαμόρφωση WireGuard στον λογαριασμό σας στο Proton VPN και έπειτα συνδεθείτε ώστε το Weaver να διαβάσει τη λίστα διακομιστών.",
  "next.vpn.providerHelp.SURFSHARK":
    "Δημιουργήστε μια διαμόρφωση WireGuard στην ενότητα Manual setup του λογαριασμού σας στο Surfshark.",
  "next.vpn.providerHelp.WINDSCRIBE":
    "Δημιουργήστε μια διαμόρφωση WireGuard με το config generator του Windscribe.",
  "next.refusal.VPN_ACCOUNT_NOT_FOUND":
    "Ο λογαριασμός παρόχου δεν υπάρχει πλέον.",
  "next.refusal.VPN_ACCOUNT_LIMIT_REACHED":
    "Μπορούν να συνδεθούν το πολύ {{limit}} λογαριασμοί παρόχων.",
  "next.refusal.VPN_ACCOUNT_LABEL_LENGTH":
    "Το όνομα ενός λογαριασμού μπορεί να έχει το πολύ {{max}} χαρακτήρες.",
  "next.refusal.VPN_ACCOUNT_NEEDS_SIGN_IN":
    "Ο λογαριασμός πρέπει πρώτα να συνδεθεί ξανά.",
  "next.refusal.VPN_SIGN_IN_CREDENTIALS_MISSING":
    "Αυτός ο πάροχος χρειάζεται το email και τον κωδικό πρόσβασης του λογαριασμού.",
  "next.refusal.VPN_PROVIDER_UNKNOWN": "Αυτός ο πάροχος δεν υποστηρίζεται.",
  "next.refusal.VPN_SIGN_IN_NOT_SUPPORTED":
    "Αυτός ο πάροχος δεν δέχεται σύνδεση.",
  "next.refusal.VPN_SERVER_FILTER_UNSUPPORTED":
    "Η λίστα αυτού του παρόχου δεν μπορεί να περιοριστεί με αυτόν τον τρόπο.",
  "next.refusal.VPN_SERVER_FILTER_LENGTH":
    "Ένα φίλτρο μπορεί να έχει το πολύ {{max}} χαρακτήρες.",
  "next.refusal.VPN_SIGN_IN_REFUSED":
    "Ο πάροχος απέρριψε το email ή τον κωδικό πρόσβασης.",
  "next.refusal.VPN_TOTP_REFUSED":
    "Ο πάροχος απέρριψε τον κωδικό δύο παραγόντων.",
  "next.refusal.VPN_TOTP_CODE_INVALID":
    "Ένας κωδικός δύο παραγόντων έχει έξι ψηφία.",
  "next.refusal.VPN_FIDO2_UNSUPPORTED":
    "Ο μόνος δεύτερος παράγοντας του λογαριασμού είναι ένα κλειδί ασφαλείας, το οποίο δεν μπορεί να χρησιμοποιήσει το Weaver. Προσθέστε μια εφαρμογή επαλήθευσης στον λογαριασμό.",
  "next.refusal.VPN_SCOPE_MISSING":
    "Η συνεδρία του παρόχου δεν έχει πρόσβαση στους διακομιστές VPN του. Ελέγξτε ότι ο λογαριασμός έχει πρόγραμμα VPN.",
  "next.refusal.VPN_SERVER_PROOF_MISMATCH":
    "Δεν ήταν δυνατή η επαλήθευση της απάντησης του παρόχου, οπότε δεν στάλθηκε τίποτα.",
  "next.refusal.VPN_PASSWORD_VERSION_UNSUPPORTED":
    "Ο κωδικός πρόσβασης αυτού του λογαριασμού χρησιμοποιεί παλαιότερο σχήμα. Αλλάξτε τον κωδικό στον πάροχο και συνδεθείτε ξανά.",
  "next.refusal.VPN_CLIENT_OUTDATED":
    "Ο πάροχος δεν δέχεται πλέον αυτή την έκδοση του Weaver. Ενημερώστε το Weaver.",
  "next.refusal.VPN_SESSION_REJECTED":
    "Ο πάροχος απέρριψε τη συνεδρία. Συνδεθείτε ξανά.",
  "next.refusal.VPN_PROVIDER_UNREACHABLE":
    "Καμία διαδρομή της προεπιλεγμένης εξερχόμενης διαδρομής δεν έφτασε στον κεντρικό υπολογιστή {{host}}.",
  "next.refusal.VPN_PROVIDER_DNS_FAILED":
    "Δεν ήταν δυνατή η επίλυση του ονόματος {{host}} στην προεπιλεγμένη εξερχόμενη διαδρομή.",
  "next.refusal.VPN_PROVIDER_ADDRESS_REFUSED":
    "Το όνομα {{host}} επιλύεται σε ιδιωτική ή τοπική διεύθυνση, οπότε το Weaver δεν επικοινώνησε με αυτόν τον κεντρικό υπολογιστή. Αν ένα φίλτρο DNS τον αποκλείει, επιτρέψτε τον.",
  "next.refusal.VPN_PROVIDER_TLS_FAILED":
    "Δεν ήταν δυνατή η επαλήθευση του πιστοποιητικού του κεντρικού υπολογιστή {{host}}. Αυτό μπορεί να το προκαλέσει ένα proxy ή ένα εργαλείο ασφαλείας που επιθεωρεί το HTTPS.",
  "next.refusal.VPN_PROVIDER_TIMED_OUT":
    "Ο κεντρικός υπολογιστής {{host}} δεν απάντησε εγκαίρως.",
  "next.refusal.VPN_PROVIDER_CONNECTION_REFUSED":
    "Ο κεντρικός υπολογιστής {{host}} απέρριψε τη σύνδεση. Αν ένα φίλτρο DNS τον αποκλείει, επιτρέψτε τον.",
  "next.refusal.VPN_PROVIDER_CONNECTION_FAILED":
    "Ο κεντρικός υπολογιστής {{host}} έκλεισε τη σύνδεση πριν απαντήσει.",
  "next.refusal.VPN_PROVIDER_REDIRECTED":
    "Ο κεντρικός υπολογιστής {{host}} απάντησε με ανακατεύθυνση, την οποία το Weaver δεν ακολουθεί για αυτό το αίτημα.",
  "next.refusal.VPN_PROVIDER_BAD_RESPONSE":
    "Δεν ήταν δυνατή η ανάγνωση της απάντησης του παρόχου.",
  "next.refusal.VPN_PROVIDER_ERROR":
    "Ο πάροχος απέρριψε το αίτημα (HTTP {{status}}).",
  "next.refusal.VPN_VERIFICATION_INVALID":
    "Το διακριτικό επαλήθευσης και η μέθοδος δίνονται μαζί.",
  "next.refusal.VPN_SERVER_NOT_FOUND":
    "Ένας επιλεγμένος διακομιστής δεν εμφανίζεται πλέον στη λίστα. Ανανεώστε τη λίστα και επιλέξτε ξανά.",
  "next.refusal.VPN_SERVER_SELECTION_INVALID":
    "Επιλέξτε από 1 έως {{max}} διαφορετικούς διακομιστές.",
  "next.posting.refusal.POSTING_DISABLED":
    "Η δημοσίευση είναι απενεργοποιημένη. Ενεργοποιήστε τη στις Ρυθμίσεις.",
  "next.posting.refusal.I2P_UDP_UNSUPPORTED":
    "Οι tracker UDP στο I2P χρειάζονται τον ενσωματωμένο δρομολογητή I2P στη διαδρομή όπου γίνεται seed αυτό το torrent.",

  // Posting
  "next.nav.upload": "Αποστολές",
  "next.posting.saveFailed":
    "Δεν ήταν δυνατή η αποθήκευση της ρύθμισης δημοσίευσης.",
  "next.posting.tab.settings": "Προεπιλογές και προφίλ",
  "next.posting.jobs": "Εργασίες αποστολής",
  "next.posting.listFailed":
    "Δεν ήταν δυνατή η ανάγνωση των εργασιών αποστολής.",
  "next.posting.emptyTitle": "Δεν υπάρχουν εργασίες αποστολής",
  "next.posting.loadMore": "Φόρτωση περισσότερων",
  "next.posting.allStatuses": "Όλες οι καταστάσεις",
  "next.posting.statusFilter": "Κατάσταση",
  "next.posting.name": "Όνομα",
  "next.posting.statusColumn": "Κατάσταση",
  "next.posting.progressColumn": "Πρόοδος",
  "next.posting.size": "Μέγεθος",
  "next.posting.status.QUEUED": "Σε ουρά",
  "next.posting.status.PREPARING": "Προετοιμασία",
  "next.posting.status.POSTING": "Δημοσίευση",
  "next.posting.status.CHECKING": "Έλεγχος",
  "next.posting.status.PAUSED": "Σε παύση",
  "next.posting.status.HELD": "Σε αναμονή",
  "next.posting.status.POSTED": "Δημοσιεύτηκε",
  "next.posting.status.FAILED": "Απέτυχε",
  "next.posting.status.CANCELLED": "Ακυρώθηκε",
  "next.posting.status.HASHING": "Υπολογισμός hash",
  "next.posting.status.CREATED": "Δημιουργήθηκε",
  "next.posting.kind.USENET": "Usenet",
  "next.posting.kind.TORRENT": "Torrent",
  "next.posting.kindColumn": "Είδος",
  "next.posting.hashedPieces": "Κομμάτια με hash",
  "next.posting.newTorrent": "Νέο torrent",
  "next.posting.upload": "Αποστολή",
  "next.posting.addUsenet": "Αποστολή στο Usenet",
  "next.posting.addTorrent": "Δημιουργία torrent",
  "next.posting.optIn.title": "Αποστολές στο Usenet",
  "next.posting.optIn.body":
    "Ανεβάζετε μόνο αρχεία που σας ανήκουν ή έχετε δικαίωμα να διανείμετε. Τα άρθρα που δημοσιεύτηκαν δεν ανακαλούνται.",
  "next.posting.optIn.confirm":
    "Κατανοώ. Θα χρησιμοποιώ το Weaver μόνο για να ανεβάζω στο Usenet αρχεία που μου ανήκουν ή έχω άδεια να διανείμω.",
  "next.posting.optIn.adminBody":
    "Οι αποστολές στο Usenet είναι απενεργοποιημένες. Ένας διαχειριστής μπορεί να τις ενεργοποιήσει.",
  "next.posting.optIn.close": "Κλείσιμο",
  "next.posting.optOut.button": "Απενεργοποίηση αποστολών στο Usenet",
  "next.posting.optOut.body":
    "Οι εργασίες Usenet στην ουρά και σε εξέλιξη κρατούνται μέχρι να ενεργοποιηθούν ξανά οι αποστολές στο Usenet.",
  "next.posting.optOut.confirm": "Απενεργοποίηση",
  "next.posting.chooseFile": "Επιλογή αρχείου",
  "next.posting.chooseFolder": "Επιλογή φακέλου",
  "next.posting.pieceSizeAuto": "Αυτόματο",
  "next.posting.torrent.title": "Torrent",
  "next.posting.torrent.source": "Πηγή",
  "next.posting.torrent.format": "Μορφή",
  "next.posting.torrent.pieceSize": "Μέγεθος κομματιού",
  "next.posting.torrent.pieces": "Κομμάτια",
  "next.posting.torrent.private": "Ιδιωτικό",
  "next.posting.torrent.i2p": "Torrent I2P",
  "next.posting.torrent.trackers": "Tracker",
  "next.posting.torrent.webSeeds": "Web seed",
  "next.posting.torrent.notUrl":
    "Η γραμμή {{lines}} δεν είναι URL, π.χ. {{example}}",
  "next.posting.torrent.comment": "Σχόλιο",
  "next.posting.torrent.infoSource": "Ετικέτα πηγής",
  "next.posting.torrent.ignoreDotfiles": "Παράλειψη κρυφών αρχείων",
  "next.posting.torrent.startSeeding": "Έναρξη seeding",
  "next.posting.torrent.infoHashV1": "Info hash v1",
  "next.posting.torrent.infoHashV2": "Info hash v2",
  "next.posting.torrent.seeding": "Seeding",
  "next.posting.torrentFormat.HYBRID": "Υβριδικό (v1 + v2)",
  "next.posting.torrentFormat.V1": "v1",
  "next.posting.torrentFormat.V2": "v2",
  "next.posting.openTorrent": "Άνοιγμα torrent",
  "next.posting.downloadTorrent": "Λήψη .torrent",
  "next.posting.torrentFileFailed": "Δεν ήταν δυνατή η λήψη του .torrent.",
  "next.posting.addTrackerTorrent": "Προσθήκη του .torrent του tracker",
  "next.posting.trackerTorrentFailed":
    "Δεν ήταν δυνατή η προσθήκη του .torrent του tracker.",
  "next.posting.trackerOutcome.REPLACED":
    "Το αντίγραφο του tracker κάνει πλέον seeding στη θέση του torrent που δημιουργήθηκε.",
  "next.posting.trackerOutcome.ALREADY_SEEDING":
    "Γίνεται ήδη seeding: προστέθηκαν σε αυτό οι tracker του αντιγράφου του tracker.",
  "next.posting.backToJobs": "Πίσω στις εργασίες",
  "next.posting.jobGone": "Η εργασία δεν βρέθηκε",
  "next.posting.downloadNzb": "Λήψη NZB",
  "next.posting.downloadFailedNzb": "Λήψη ελλιπούς NZB",
  "next.posting.nzbFailed": "Δεν ήταν δυνατή η λήψη του NZB.",
  "next.posting.remove": "Αφαίρεση εργασίας",
  "next.posting.removeBody":
    "Αφαίρεση της εργασίας {{name}}, του NZB της και των αρχείων προετοιμασίας της; Τα άρθρα που έχουν ήδη δημοσιευτεί παραμένουν στους διακομιστές.",
  "next.posting.error": "Σφάλμα",
  "next.posting.postedArticles": "Δημοσιευμένα άρθρα",
  "next.posting.sentArticles": "Απεσταλμένα άρθρα",
  "next.posting.checkedArticles": "Ελεγμένα άρθρα",
  "next.posting.sentBytes": "Απεστάλησαν",
  "next.posting.failedTries": "Αποτυχημένες προσπάθειες",
  "next.posting.reposts": "Αναδημοσιεύσεις",
  "next.posting.heldBy": "Σε αναμονή",
  "next.posting.hold.POSTING_HELD_UPLOAD_QUOTA":
    "Η ποσόστωση αποστολής εξαντλήθηκε",
  "next.posting.hold.POSTING_HELD_UPLOAD_LIMIT_ZERO":
    "Το όριο αποστολής είναι μηδέν",
  "next.posting.hold.POSTING_HELD_ROUTE_DOWN":
    "Η διαδρομή δημοσίευσης είναι εκτός λειτουργίας",
  "next.posting.hold.POSTING_HELD_SERVER_UNREACHABLE":
    "Ο διακομιστής δεν είναι προσβάσιμος· γίνονται νέες προσπάθειες",
  "next.posting.hold.POSTING_HELD_CONNECTIONS_BUSY":
    "Όλες οι συνδέσεις του διακομιστή είναι σε χρήση· αναμονή για μία",
  "next.posting.elapsed": "Χρόνος που πέρασε",
  "next.posting.saveAsDefaults": "Αποθήκευση ως προεπιλογές μου",
  "next.posting.saveAsProfile": "Αποθήκευση ως προφίλ",
  "next.posting.savedDefaults": "Οι προεπιλογές αποθηκεύτηκαν.",
  "next.posting.savedProfile": "Το προφίλ {{name}} αποθηκεύτηκε.",
  "next.posting.layersFailed":
    "Δεν ήταν δυνατή η ανάγνωση των προεπιλογών και των προφίλ δημοσίευσης.",
  "next.posting.baseDir": "Βασικός φάκελος",
  "next.posting.inputs": "Αρχεία και φάκελοι",
  "next.posting.removeInput": "Αφαίρεση από την εργασία",
  "next.posting.addFile": "Προσθήκη αρχείου",
  "next.posting.addFolder": "Προσθήκη φακέλου",
  "next.posting.profile": "Προφίλ",
  "next.posting.noProfile": "Χωρίς προφίλ",
  "next.posting.newJob": "Νέα εργασία",
  "next.posting.overrides": "Ρυθμίσεις για αυτή την εργασία",
  "next.posting.plan": "Προεπισκόπηση",
  "next.posting.planFiles": "Αρχεία",
  "next.posting.planArticles": "Άρθρα",
  "next.posting.planPayload": "Περιεχόμενο",
  "next.posting.planRecovery": "Ανάκτηση",
  "next.posting.planStaging": "Χώρος προετοιμασίας",
  "next.posting.planArchive": "Αρχειοθήκη",
  "next.posting.planEmpty": "Κενές εγγραφές",
  "next.posting.planEmptyPacked":
    "{{files}} και {{folders}}: μέσα στην αρχειοθήκη",
  "next.posting.planEmptyLeftOut":
    "{{files}} και {{folders}}: δεν δημοσιεύονται",
  "next.posting.planEmptyRecorded":
    "{{files}} και {{folders}}: καταγράφονται στο σύνολο PAR3",
  "next.posting.cancelJob": "Ακύρωση εργασίας",
  "next.posting.keepJob": "Διατήρηση εργασίας",
  "next.posting.cancelBody":
    "Ακύρωση της εργασίας {{name}}; Τα αρχεία προετοιμασίας της διαγράφονται. Τα άρθρα που έχουν ήδη δημοσιευτεί παραμένουν στους διακομιστές.",
  "next.posting.planEmptyFiles.one": "{{count}} αρχείο",
  "next.posting.planEmptyFiles.other": "{{count}} αρχεία",
  "next.posting.planEmptyFolders.one": "{{count}} φάκελος",
  "next.posting.planEmptyFolders.other": "{{count}} φάκελοι",
  "next.posting.planRecoveryNote":
    "Τα αρχεία ανάκτησης που δημοσιεύονται με την εργασία: {{share}} του περιεχομένου.",
  "next.posting.planRecoveryNoteBare":
    "Τα αρχεία ανάκτησης που δημοσιεύονται με την εργασία.",
  "next.posting.range": "{{min}} έως {{max}}",
  "next.posting.rangeAtLeast": "{{min}} ή περισσότερα",
  "next.posting.allowed": "Επιτρέπεται: {{range}}.",
  "next.posting.invalidWhole": "Εισαγάγετε ακέραιο αριθμό, {{range}}.",
  "next.posting.invalidRange": "Εκτός εύρους: {{range}}.",
  "next.posting.preview": "Προεπισκόπηση",
  "next.posting.start": "Έναρξη",
  "next.posting.profileName": "Όνομα προφίλ",
  "next.posting.field.groups": "Ομάδες ειδήσεων",
  "next.posting.field.from": "Αποστολέας (From)",
  "next.posting.field.domain": "Τομέας Message-ID",
  "next.posting.field.obfuscation": "Συσκότιση",
  "next.posting.field.articleBytes": "Μέγεθος άρθρου",
  "next.posting.field.lineLength": "Μήκος γραμμής",
  "next.posting.field.check": "Έλεγχος άρθρων",
  "next.posting.field.checkDelayMs": "Καθυστέρηση ελέγχου",
  "next.posting.field.recovery": "Ανάκτηση",
  "next.posting.field.recoveryPercent": "Ανάκτηση %",
  "next.posting.field.packaging": "Συσκευασία",
  "next.posting.field.compress": "Συμπίεση",
  "next.posting.field.laneCount": "Συνδέσεις",
  "next.posting.layer.JOB": "Ορίστηκε για αυτή την εργασία",
  "next.posting.layer.PROFILE": "Από το προφίλ",
  "next.posting.layer.DEFAULTS": "Από τις προεπιλογές σας",
  "next.posting.layer.BUILT_IN": "Προεπιλογή",
  "next.posting.everyConnection": "Όλες οι συνδέσεις",
  "next.posting.notSet": "Δεν έχει οριστεί",
  "next.posting.randomFrom": "Τυχαίο",
  "next.posting.inherit": "Κληρονομείται ({{value}})",
  "next.posting.on": "Ενεργό",
  "next.posting.off": "Ανενεργό",
  "next.posting.obfuscation.NONE": "Καμία",
  "next.posting.obfuscation.NAMES": "Ονόματα",
  "next.posting.obfuscation.FULL": "Πλήρης",
  "next.posting.recovery.NONE": "Καμία",
  "next.posting.recovery.PAR_2": "PAR2",
  "next.posting.recovery.PAR_2_AND_PAR_3": "PAR2 και PAR3",
  "next.posting.packaging.DIRECT": "Απευθείας",
  "next.posting.packaging.SEVEN_Z": "Αρχειοθήκη 7z",
  "next.posting.encrypt": "Κρυπτογράφηση με κωδικό",
  "next.posting.generatePassword": "Δημιουργία κωδικού",
  "next.posting.archivePassword": "Κωδικός αρχείου",
  "next.posting.passwordInNzb": "Βάλε τον κωδικό στο NZB",
  "next.posting.passwordInNzbShort": "Κωδικός στο NZB",
  "next.posting.showPassword": "Εμφάνιση κωδικού",
  "next.posting.hidePassword": "Απόκρυψη κωδικού",
  "next.posting.copyPassword": "Αντιγραφή κωδικού",
  "next.posting.refusal.EMPTY": "Πληκτρολόγησε κωδικό ή δημιούργησε έναν.",
  "next.posting.refusal.TOO_LONG": "Ο κωδικός ξεπερνά τους 128 χαρακτήρες.",
  "next.posting.refusal.CONTROL_CHARACTER":
    "Ο κωδικός περιέχει χαρακτήρα ελέγχου.",
  "next.posting.refusal.NEEDS_7Z": "Ο κωδικός απαιτεί συσκευασία 7z.",
  "next.posting.refusal.POSTING_PASSWORD_NEEDS_KEY":
    "Το Weaver δεν έχει αποθηκευμένο κλειδί κρυπτογράφησης, οπότε δεν μπορεί να κρατήσει τον κωδικό.",
  "next.posting.reset": "Επαναφορά",
  "next.posting.defaults": "Οι προεπιλογές μου",
  "next.posting.profiles": "Προφίλ",
  "next.posting.addProfile": "Προσθήκη προφίλ",
  "next.posting.noProfiles": "Δεν υπάρχουν αποθηκευμένα προφίλ.",
  "next.posting.deleteProfile": "Διαγραφή προφίλ",
  "next.posting.deleteProfileBody":
    "Διαγραφή του προφίλ {{name}}; Οι εργασίες που έχουν ήδη δημιουργηθεί διατηρούν τις ρυθμίσεις τους.",
  "next.providers.posting": "Δημοσίευση",
  "next.providers.postingAllowed": "Να επιτρέπεται η δημοσίευση",
  "next.providers.postingAllowedHelp":
    "Οι εργασίες δημοσίευσης μπορούν να δημοσιεύουν σε αυτόν τον διακομιστή.",
  "next.providers.postingDownloadRoute": "Χρήση της διαδρομής λήψης",
  "next.providers.postingDownloadRouteHelp":
    "Όταν είναι απενεργοποιημένο, οι δημοσιεύσεις φεύγουν από δική τους διαδρομή, που ορίζεται παρακάτω.",
  "next.providers.testPosting": "Δοκιμή διαδρομής δημοσίευσης",
  "next.posting.hold.POSTING_HELD_SERVER_BACKING_OFF":
    "Ο διακομιστής είχε σφάλματα σύνδεσης· αναμονή για νέα σύνδεση",
  "next.posting.hold.POSTING_HELD_SERVER_BUSY":
    "Ο διακομιστής δεν δίνει σύνδεση προς το παρόν· νέα προσπάθεια σύντομα",
  "next.posting.hold.POSTING_HELD_SERVER_REFUSED":
    "Ο διακομιστής απέρριψε τη σύνδεση του λογαριασμού· αναμονή για νέα προσπάθεια",
  "next.posting.hold.POSTING_HELD_NOT_PERMITTED":
    "Ο διακομιστής απέρριψε τη δημοσίευση· αναμονή για νέα προσπάθεια",
  "next.posting.errorCode.POSTING_SERVER_REFUSED":
    "Όλοι οι διακομιστές απέρριψαν τον λογαριασμό ή τη σύνδεσή του",
  "next.posting.errorCode.POSTING_NOT_PERMITTED":
    "Όλοι οι διακομιστές απέρριψαν τη δημοσίευση",
  "next.posting.reason.REJECTED":
    "Ο διακομιστής απέρριψε ένα άρθρο, ακόμη και με νέο Message-ID",
  "next.posting.reason.CHECK_NEVER_FOUND":
    "Ένα άρθρο δεν βρέθηκε ποτέ στον διακομιστή μετά τη δημοσίευση",
  "next.posting.reason.RESENDS_EXHAUSTED":
    "Ένα άρθρο στάλθηκε ξανά πάρα πολλές φορές μετά από σφάλματα του διακομιστή",
  "next.posting.reason.SERVER_ERRORS_EXHAUSTED":
    "Ο διακομιστής απάντησε με σφάλμα σε ένα άρθρο πάρα πολλές φορές",
  "next.posting.reason.LOST_SENDS_EXHAUSTED":
    "Η σύνδεση ενός άρθρου διακόπηκε πάρα πολλές φορές",
  "next.posting.reason.INPUT_CHANGED":
    "Ένα αρχείο εισόδου άλλαξε κατά τη δημοσίευση",
  "next.posting.reason.INPUT_UNREADABLE":
    "Δεν ήταν δυνατή η ανάγνωση ενός αρχείου εισόδου κατά τη δημοσίευση",
  "next.posting.lastTry": "Τελευταία προσπάθεια",
  "next.posting.lastTry.server": "Διακομιστής",
  "next.posting.lastTry.stage": "Στάδιο",
  "next.posting.lastTry.reply": "Τελευταία απάντηση",
  "next.posting.lastTry.sends": "Αποστολές",
  "next.posting.stage.DIAL": "Δημιουργία σύνδεσης",
  "next.posting.stage.LOGIN": "Σύνδεση λογαριασμού",
  "next.posting.stage.AT_POST": "Στην εντολή POST",
  "next.posting.stage.SENDING": "Αποστολή του άρθρου",
  "next.posting.stage.AWAITING_REPLY": "Αναμονή για την απάντηση",
  "next.posting.stage.CHECK": "Έλεγχος",
  "next.posting.serverPostingRoute": "Δική της διαδρομή αποστολής",
  "next.posting.serverDownloadRoute": "Ίδια διαδρομή με τις λήψεις",
  "next.posting.noPostingServers":
    "Κανένας διακομιστής δεν επιτρέπει δημοσίευση.",
  "next.posting.allPostingServers":
    "Όλοι οι διακομιστές που επιτρέπουν δημοσίευση",
  "next.posting.useProfileServers": "Χρήση των διακομιστών του προφίλ",
  "next.posting.addServer": "Προσθήκη διακομιστή",
  "next.posting.removeServer": "Αφαίρεση διακομιστή",
  "next.posting.serverPostingDisabled": "Η δημοσίευση είναι απενεργοποιημένη",
  "next.posting.serverOff": "Ο διακομιστής είναι απενεργοποιημένος",
  "next.posting.enablePosting": "Να επιτρέπεται η δημοσίευση",
  "next.posting.serverGone": "Διακομιστής {{id}}, διαγραμμένος",
  "next.posting.renamedTitle.one": "{{count}} αρχείο θα αλλάξει όνομα",
  "next.posting.renamedTitle.other": "{{count}} αρχεία θα αλλάξουν όνομα",
  "next.posting.renamedMore.one": "{{count}} ακόμη, δεν εμφανίζεται",
  "next.posting.renamedMore.other": "{{count}} ακόμη, δεν εμφανίζονται",
  "next.posting.renameReason.NOT_UTF8": "Δεν είναι UTF-8",
  "next.posting.renameReason.CONTROL_CHARACTER": "Χαρακτήρας ελέγχου",
  "next.posting.renameReason.NOT_ALLOWED_IN_PAR3": "Δεν επιτρέπεται στο PAR3",
  "next.posting.renameReason.TOO_LONG": "Πολύ μεγάλο για γραμμή κεφαλίδας",
  "next.posting.renameReason.DUPLICATE_AFTER_CLEANING":
    "Ίδιο όνομα με άλλο αρχείο",
  "next.posting.renameReason.SAME_NAME_IN_ANOTHER_FOLDER":
    "Ίδιο όνομα με αρχείο σε άλλον φάκελο",
  "next.posting.renameSetName":
    "Στο σύνολο ανάκτησης ή στο συμπιεσμένο αρχείο: {{name}}",
  "next.posting.leftOutTitle.one": "Παραλείφθηκε {{count}} αρχείο συστήματος",
  "next.posting.leftOutTitle.other":
    "Παραλείφθηκαν {{count}} αρχεία συστήματος",
  "next.posting.planFolders": "Φάκελοι",
  "next.posting.planFoldersKept":
    "Τα αρχεία δημοσιεύονται με τα δικά τους ονόματα· μόνο το σύνολο ανάκτησης ή το συμπιεσμένο αρχείο διατηρεί τους φακέλους τους.",
  "next.posting.planFoldersLost":
    "Τα αρχεία δημοσιεύονται με τα δικά τους ονόματα και τίποτα δεν διατηρεί τους φακέλους τους: μια λήψη τα βάζει όλα σε έναν φάκελο.",
  "next.posting.lastTry.messageId": "Message-ID",
  "next.posting.lastTry.messageIds": "Message-IDs",
  "next.nav.more": "Περισσότερα",
  "next.shell.mainNavigation": "Κύρια πλοήγηση",
  "next.more.tools": "Εργαλεία",
  "next.downloads.leftShort": "απομένουν {{size}}",
  "next.downloads.left.one": "Απομένει {{count}} λήψη",
  "next.downloads.left.other": "Απομένουν {{count}} λήψεις",
  "next.appearance.customProgress": "Προσαρμοσμένα",
  "next.menu.open": "Άνοιγμα",
  "next.menu.copyName": "Αντιγραφή ονόματος",
  "next.menu.nameCopied": "Το όνομα αντιγράφηκε",
  "next.menu.copyFailed": "Δεν ήταν δυνατή η αντιγραφή",
  "next.menu.actionsFor": "Ενέργειες για: {{name}}",
  "next.rules.builder.when": "Όταν",
  "next.rules.builder.then": "Τότε",
  "next.rules.builder.joinAll": "Όλες οι συνθήκες",
  "next.rules.builder.joinAny": "Οποιαδήποτε συνθήκη",
  "next.rules.builder.field": "Πεδίο",
  "next.rules.builder.comparison": "Σύγκριση",
  "next.rules.builder.value": "Τιμή",
  "next.rules.builder.action": "Ενέργεια",
  "next.rules.builder.addCondition": "Προσθήκη συνθήκης",
  "next.rules.builder.addAction": "Προσθήκη ενέργειας",
  "next.rules.section.SUBJECT": "Λήψη",
  "next.rules.section.FACTS": "Στοιχεία",
  "next.rules.comparison.IS_TRUE": "είναι αληθές",
  "next.rules.comparison.IS_FALSE": "είναι ψευδές",
  "next.rules.comparison.EQUALS": "είναι",
  "next.rules.comparison.NOT_EQUALS": "δεν είναι",
  "next.rules.comparison.GREATER_THAN": "είναι πάνω από",
  "next.rules.comparison.GREATER_OR_EQUAL": "είναι τουλάχιστον",
  "next.rules.comparison.LESS_THAN": "είναι κάτω από",
  "next.rules.comparison.LESS_OR_EQUAL": "είναι το πολύ",
  "next.rules.comparison.IS_ONE_OF": "είναι ένα από",
  "next.rules.comparison.IS_NOT_ONE_OF": "δεν είναι ένα από",
  "next.rules.comparison.CONTAINS": "περιέχει",
  "next.rules.comparison.NOT_CONTAINS": "δεν περιέχει",
  "next.rules.comparison.CONTAINS_ANY": "περιέχει κάποιο από",
  "next.rules.comparison.CONTAINS_NONE": "δεν περιέχει κανένα από",
  "next.rules.comparison.IS_EMPTY": "είναι κενό",
  "next.rules.comparison.IS_NOT_EMPTY": "δεν είναι κενό",
  "next.rules.comparison.HAS_VALUE": "έχει τιμή",
  "next.rules.comparison.HAS_NO_VALUE": "δεν έχει τιμή",
  "next.rules.field.age": "Ηλικία",
  "next.rules.field.runUploaded": "Απεστάλησαν σε αυτή την εκτέλεση",
  "next.rules.field.runDownloaded": "Λήφθηκαν σε αυτή την εκτέλεση",
  "next.rules.field.have": "Διαθέσιμα δεδομένα",
  "next.rules.field.wanted": "Μέγεθος επιθυμητών αρχείων",
  "next.rules.field.remaining": "Απομένουν",
  "next.rules.field.peersSeeding": "Συνδεδεμένοι seed",
  "next.rules.field.peersLeeching": "Συνδεδεμένοι leech",
  "next.rules.field.swarmSeeds": "Seed στο σμήνος",
  "next.rules.field.swarmLeechers": "Leech στο σμήνος",
  "next.rules.field.active": "Ενεργός χρόνος",
  "next.rules.field.seedingRun": "Χρόνος seeding χωρίς διακοπή",
  "next.rules.field.idle": "Χρόνος αδράνειας",
  "next.rules.field.completedFor": "Χρόνος από την ολοκλήρωση",
  "next.rules.field.lastSeenComplete":
    "Χρόνος από την τελευταία πλήρη εμφάνιση",
  "next.rules.field.crossSeed": "Cross-seed",
  "next.rules.field.infohash": "Info hash",
  "next.rules.field.originalName": "Αρχικό όνομα",
  "next.rules.field.trackerHosts": "Διακομιστές tracker",
  "next.rules.field.trackerStatus": "Κατάσταση tracker",
  "next.rules.field.queuePosition": "Θέση στην ουρά",
  "next.rules.field.pausedBy": "Σε παύση από",
  "next.rules.field.diskFree": "Ελεύθερος χώρος",
  "next.rules.field.completedFiles": "Ολοκληρωμένα αρχεία",
  "next.rules.field.recoveryLeft": "Αρχεία ανάκτησης που απομένουν",
  "next.rules.field.hasPassword": "Έχει κωδικό",
  "next.rules.field.acceptedArticles": "Αποδεκτά άρθρα",
  "next.rules.field.errorCode": "Κωδικός σφάλματος",
  "next.rules.choice.kind.usenet_upload": "Αποστολή στο Usenet",
  "next.rules.choice.kind.torrent_upload": "Αποστολή torrent",
  "next.rules.choice.paused_by.wifi": "Wi-Fi",
  "next.rules.choice.state.queued": "Σε ουρά",
  "next.rules.choice.state.checking": "Έλεγχος",
  "next.rules.choice.state.fetching_metadata": "Λήψη μεταδεδομένων",
  "next.rules.choice.state.downloading": "Λήψη",
  "next.rules.choice.state.stalled": "Σε στάση",
  "next.rules.choice.state.needs_certificate": "Χρειάζεται πιστοποιητικό",
  "next.rules.choice.state.seeding": "Seeding",
  "next.rules.choice.state.paused": "Σε παύση",
  "next.rules.choice.state.files_missing": "Λείπουν αρχεία",
  "next.rules.choice.state.stopped": "Σταματημένο",
  "next.rules.choice.state.moving": "Μετακίνηση",
  "next.rules.choice.state.processing": "Επεξεργασία",
  "next.rules.choice.state.complete": "Ολοκληρώθηκε",
  "next.rules.choice.state.partial": "Μερική",
  "next.rules.choice.state.failed": "Απέτυχε",
  "next.rules.choice.state.preparing": "Προετοιμασία",
  "next.rules.choice.state.posting": "Δημοσίευση",
  "next.rules.choice.state.held": "Σε αναμονή",
  "next.rules.choice.state.posted": "Δημοσιεύτηκε",
  "next.rules.choice.state.cancelled": "Ακυρώθηκε",
  "next.rules.choice.state.created": "Δημιουργήθηκε",
  "next.rules.choice.tracker_statuses.not_contacted": "Χωρίς επικοινωνία",
  "next.rules.choice.tracker_statuses.working": "Λειτουργεί",
  "next.rules.choice.tracker_statuses.not_working": "Δεν λειτουργεί",
  "next.rules.choice.tracker_statuses.tracker_error": "Σφάλμα tracker",
  "next.rules.choice.tracker_statuses.unreachable": "Μη προσβάσιμος",
  "next.rules.choice.tracker_statuses.disabled": "Απενεργοποιημένος",
  "next.rules.choice.tracker_statuses.unsupported": "Δεν υποστηρίζεται",
  "next.rules.builder.problem.UNFINISHED": "Ελλιπές",
  "next.rules.builder.problem.NOT_A_NUMBER": "Δεν είναι αριθμός",
  "next.rules.builder.problem.NOT_WHOLE": "Πρέπει να είναι ακέραιος αριθμός",
  "next.rules.builder.problem.NEGATIVE": "Δεν μπορεί να είναι αρνητικό",
  "next.rules.builder.problem.TOO_LARGE": "Πολύ μεγάλο",
  "next.rules.builder.problem.TOO_LONG": "Πολύ μακρύ",
  "next.rules.builder.problem.TOO_MANY": "Πάρα πολλές τιμές",
  "next.rules.builder.problem.EMPTY": "Χρειάζεται τιμή",
  "next.rules.builder.problem.NOT_A_CHOICE": "Δεν είναι μία από τις επιλογές",
  "next.rules.editor.builder": "Φόρμα",
  "next.rules.editor.rego": "Rego",
  "next.rules.editor.editAsRego": "Επεξεργασία ως Rego",
  "next.rules.builder.problem.UNREPRESENTABLE":
    "Περιέχει χαρακτήρα που δεν επιτρέπεται",
  "next.rules.builder.problem.DUPLICATE": "Συγκρούεται με άλλη ενέργεια",
  "next.rules.mode.label": "Λειτουργία",
  "next.rules.mode.DISABLED": "Ανενεργός",
  "next.rules.mode.DRY_RUN": "Δοκιμαστική εκτέλεση",
  "next.rules.mode.ENABLED": "Ενεργός",
  "next.rules.dryRunReason.EDITED": "Τροποποιήθηκε",
  "next.rules.dryRunReason.RESTORED": "Επαναφέρθηκε",
  "next.rules.dryRunReason.MASS_MATCH": "Πάρα πολλές αντιστοιχίες",
  "next.rules.list.add": "Προσθήκη κανόνα",
  "next.rules.list.matches": "Αντιστοιχίες",
  "next.rules.list.lastAction": "Τελευταία ενέργεια",
  "next.rules.list.held": "Σε αναμονή",
  "next.rules.list.failing": "Αποτυγχάνει",
  "next.rules.enable.title": "Ενεργοποίηση κανόνα",
  "next.rules.enable.matches": "Αντιστοιχίες",
  "next.rules.enable.private": "Ιδιωτικά torrent",
  "next.rules.enable.shortOfGoal": "Κάτω από τον στόχο seeding",
  "next.rules.enable.confirm": "Ενεργοποίηση",
  "next.rules.candidate.MATCHED": "Αντιστοιχεί",
  "next.rules.candidate.WAITING": "Σε αναμονή",
  "next.rules.candidate.ACTED": "Εκτελέστηκε",
  "next.rules.candidates.none": "Καμία αντιστοιχία",
  "next.rules.column.download": "Λήψη",
  "next.rules.column.state": "Κατάσταση",
  "next.rules.column.firstMatch": "Πρώτη αντιστοιχία",
  "next.rules.column.due": "Προθεσμία",
  "next.rules.column.time": "Ώρα",
  "next.rules.column.rule": "Κανόνας",
  "next.rules.column.action": "Ενέργεια",
  "next.rules.column.result": "Αποτέλεσμα",
  "next.rules.action.ADD_TAG": "Προσθήκη ετικέτας",
  "next.rules.action.REMOVE_TAG": "Αφαίρεση ετικέτας",
  "next.rules.action.SET_UPLOAD_LIMIT": "Όριο αποστολής",
  "next.rules.action.SET_DOWNLOAD_LIMIT": "Όριο λήψης",
  "next.rules.action.PAUSE": "Παύση",
  "next.rules.action.RESUME": "Συνέχιση",
  "next.rules.action.STOP_SEEDING": "Διακοπή seeding",
  "next.rules.action.RUN_SCRIPT": "Εκτέλεση σεναρίου",
  "next.rules.action.noLimit": "Χωρίς όριο",
  "next.rules.result.APPLIED": "Εφαρμόστηκε",
  "next.rules.result.NO_MATCH_AT_EXECUTION": "Δεν αντιστοιχεί πλέον",
  "next.rules.result.UNKNOWN_AT_EXECUTION": "Άγνωστα στοιχεία",
  "next.rules.result.NOT_APPLICABLE": "Δεν ισχύει",
  "next.rules.result.JOB_GONE": "Η λήψη δεν υπάρχει πια",
  "next.rules.result.FAILED": "Απέτυχε",
  "next.rules.actions.none": "Καμία ενέργεια",
  "next.rules.template.tag-private": "Ετικέτα σε ιδιωτικά torrent",
  "next.rules.template.limit-upload-after-ratio":
    "Όριο αποστολής μετά την αναλογία",
  "next.rules.template.stop-idle-seeds": "Διακοπή ανενεργών seed",
  "next.rules.template.pause-stalled": "Παύση κολλημένων λήψεων",
  "next.rules.template.tag-failed-uploads": "Ετικέτα σε αποτυχημένες αποστολές",
  "next.rules.try.noMatch": "Καμία αντιστοιχία",
  "next.rules.try.held": "Αναμονή για στοιχεία",
  "next.rules.try.failed.TIME_LIMIT": "Διήρκεσε πολύ",
  "next.rules.try.failed.RUNTIME": "Σφάλμα κανόνα",
  "next.rules.try.failed.OUTPUT": "Μη έγκυρο αποτέλεσμα",
  "next.rules.try.failed.INPUT_TOO_LARGE": "Πολύ μεγάλη είσοδος",
  "next.rules.list.none": "Κανένας κανόνας",
  "next.rules.tab.actions": "Αρχείο ενεργειών",
  "next.rules.tab.revisions": "Αναθεωρήσεις",
  "next.rules.actionsPerRun": "Ενέργειες ανά εκτέλεση",
  "next.rules.check": "Έλεγχος",
  "next.rules.checked": "Δεν βρέθηκαν σφάλματα",
  "next.rules.definition": "Συνθήκες και ενέργειες",
  "next.rules.delete": "Διαγραφή κανόνα",
  "next.rules.reload": "Επαναφόρτωση",
  "next.rules.gone": "Αυτός ο κανόνας δεν υπάρχει πια.",
  "next.rules.outOfDate":
    "Αυτή η σελίδα δεν είναι ενημερωμένη. Φορτώστε την ξανά.",
  "next.rules.revision": "Αναθεώρηση",
  "next.rules.revisionGone": "Αυτή η αναθεώρηση δεν διατηρείται πια.",
  "next.rules.template.blank": "Κενός κανόνας",
  "next.rules.try.run": "Δοκιμή",
  "next.rules.try.jobId": "ID λήψης",
  "next.rules.try.noSuchJob": "Δεν υπάρχει τέτοια λήψη",
  "next.rules.health.HEALTHY": "Σε τάξη",
  "next.rules.health.REFUSED": "Έχει σφάλματα",
  "next.rules.noForm.writtenAsText": "Γραμμένος σε Rego",
  "next.rules.noForm.unknownVersion": "Φόρμα από άλλη έκδοση",
  "next.rules.noForm.unreadable": "Η φόρμα δεν διαβάζεται",
  "next.rules.reason.NO_TRACKER_ANSWER": "Καμία απάντηση από tracker",
  "next.rules.reason.NOT_READ": "Δεν έχει διαβαστεί ακόμη",
  "next.rules.outputProblem.WRONG_KIND": "Λάθος είδος τιμής",
  "next.rules.outputProblem.REFUSED": "Δεν έγινε δεκτό",
  "next.refusal.RULE_REVISION_MOVED":
    "Ο κανόνας άλλαξε από τότε που ανοίχτηκε.",
  "next.refusal.RULE_MATCHES_MOVED":
    "Ο αριθμός αντιστοιχιών άλλαξε από {{given}} σε {{found}}.",
  "next.refusal.RULE_REFUSED": "Ο κανόνας έχει σφάλματα.",
  "next.refusal.RULE_FORM_REFUSED": "Η φόρμα έχει σφάλματα.",
  "next.refusal.RULE_FORM_TOO_LARGE": "Η φόρμα είναι πολύ μεγάλη.",
  "next.refusal.RULE_TEXT_TOO_LARGE":
    "Το κείμενο του κανόνα είναι πολύ μεγάλο.",
  "next.refusal.RULE_FIELD_UNKNOWN":
    "Ο κανόνας διαβάζει πεδίο που δεν έχει αυτός ο διακομιστής.",
  "next.refusal.RULE_NAME_TAKEN": "Άλλος κανόνας έχει αυτό το όνομα.",
  "next.refusal.RULE_NAME_INVALID": "Το όνομα δεν μπορεί να χρησιμοποιηθεί.",
  "next.refusal.RULE_LIMIT_REACHED": "Δεν μπορούν να προστεθούν άλλοι κανόνες.",
  "next.refusal.RULE_REVISIONS_EXHAUSTED":
    "Ο κανόνας δεν μπορεί να αποθηκευτεί ξανά.",
  "next.refusal.RULE_POSITION_INVALID":
    "Ο κανόνας δεν μπορεί να μετακινηθεί εκεί.",
  "next.refusal.RULES_UNAVAILABLE":
    "Οι κανόνες δεν είναι διαθέσιμοι σε αυτόν τον διακομιστή.",
  "next.rules.health.FAILING": "Αποτυγχάνει",
  "next.settings.panel.rules": "Κανόνες",
  "next.webhooks.title": "Webhook",
  "next.webhooks.deliveries": "Παραδόσεις",
  "next.webhooks.add": "Προσθήκη webhook",
  "next.webhooks.edit": "Επεξεργασία webhook",
  "next.webhooks.remove": "Αφαίρεση webhook",
  "next.webhooks.removeConfirm": "Αφαίρεση του {{name}};",
  "next.webhooks.empty": "Κανένα webhook.",
  "next.webhooks.events": "Συμβάντα",
  "next.webhooks.eventName.JOB_ADDED": "Προστέθηκε λήψη",
  "next.webhooks.eventName.JOB_DOWNLOADED": "Λήφθηκαν όλα τα αρχεία",
  "next.webhooks.eventName.JOB_FINISHED": "Ολοκληρώθηκε η λήψη",
  "next.webhooks.eventName.JOB_DELETED": "Αφαιρέθηκε η λήψη",
  "next.webhooks.eventName.URL_COMPLETED": "Έγινε επεξεργασία συνδέσμου",
  "next.webhooks.eventName.FILE_DOWNLOADED": "Λήφθηκε αρχείο",
  "next.webhooks.eventName.NZB_ADDED": "Προστέθηκε NZB",
  "next.webhooks.eventName.NZB_NAMED": "Ονομάστηκε το NZB",
  "next.webhooks.eventName.NZB_DOWNLOADED": "Λήφθηκε το NZB",
  "next.webhooks.eventName.NZB_MARKED": "Επισημάνθηκε το NZB",
  "next.webhooks.eventName.NZB_DELETED": "Αφαιρέθηκε το NZB",
  "next.webhooks.eventName.TORRENT_ADDED": "Προστέθηκε torrent",
  "next.webhooks.eventName.TORRENT_DOWNLOADED": "Λήφθηκε το torrent",
  "next.webhooks.eventName.TORRENT_MARKED": "Επισημάνθηκε το torrent",
  "next.webhooks.eventName.TORRENT_DELETED": "Αφαιρέθηκε το torrent",
  "next.webhooks.eventName.SEEDING_FINISHED": "Ολοκληρώθηκε το seeding",
  "next.webhooks.eventName.SEEDING_STOPPED": "Διακόπηκε το seeding",
  "next.webhooks.eventName.QUOTA_NORMAL": "Ποσόστωση: κανονική ταχύτητα",
  "next.webhooks.eventName.QUOTA_TRICKLE": "Ποσόστωση: μειωμένη ταχύτητα",
  "next.webhooks.eventName.QUOTA_STOPPED": "Ποσόστωση: διακοπή",
  "next.webhooks.eventName.ROUTE_UP": "Διαδρομή διαθέσιμη",
  "next.webhooks.eventName.ROUTE_DOWN": "Διαδρομή εκτός λειτουργίας",
  "next.webhooks.eventGroup.jobs": "Εργασίες",
  "next.webhooks.eventGroup.usenet": "Usenet",
  "next.webhooks.eventGroup.torrents": "Torrent",
  "next.webhooks.eventGroup.quota": "Ποσόστωση",
  "next.webhooks.eventGroup.routes": "Διαδρομές",
  "next.webhooks.lastDelivery": "Τελευταία παράδοση",
  "next.webhooks.method": "Μέθοδος",
  "next.webhooks.addressSealed": "Η αποθηκευμένη διεύθυνση δεν διαβάζεται.",
  "next.webhooks.notFound": "Αυτό το webhook δεν υπάρχει πλέον.",
  "next.webhooks.body": "Σώμα",
  "next.webhooks.bodyTemplate": "Πρότυπο",
  "next.webhooks.contentType": "Τύπος περιεχομένου",
  "next.webhooks.contentType.JSON": "JSON",
  "next.webhooks.contentType.FORM": "Φόρμα",
  "next.webhooks.contentType.TEXT": "Απλό κείμενο",
  "next.webhooks.headers": "Κεφαλίδες",
  "next.webhooks.headerName": "Όνομα κεφαλίδας",
  "next.webhooks.headerValue": "Τιμή κεφαλίδας",
  "next.webhooks.addHeader": "Προσθήκη κεφαλίδας",
  "next.webhooks.signingSecret": "Μυστικό υπογραφής",
  "next.webhooks.generateSecret": "Δημιουργία",
  "next.webhooks.showSecret": "Εμφάνιση μυστικού",
  "next.webhooks.hideSecret": "Απόκρυψη μυστικού",
  "next.webhooks.copySecret": "Αντιγραφή μυστικού",
  "next.webhooks.facts": "Στοιχεία",
  "next.webhooks.factList": "Λίστα",
  "next.webhooks.factSomeEvents": "Ορισμένα συμβάντα",
  "next.webhooks.sampleEvent": "Δείγμα συμβάντος",
  "next.webhooks.send": "Αποστολή δοκιμής",
  "next.webhooks.sending": "Αποστολή…",
  "next.webhooks.sendAgain": "Αποστολή ξανά",
  "next.webhooks.webhook": "Webhook",
  "next.webhooks.event": "Συμβάν",
  "next.webhooks.httpStatus": "Κατάσταση HTTP",
  "next.webhooks.noDeliveries": "Καμία παράδοση.",
  "next.webhooks.outcome.WAITING_FOR_ROUTE": "Αναμονή για διαδρομή",
  "next.webhooks.outcome.RETRYING": "Νέα προσπάθεια",
  "next.webhooks.outcome.DROPPED": "Απορρίφθηκε",
  "next.webhooks.failure.HTTP_STATUS": "HTTP {{status}}",
  "next.webhooks.failure.BAD_ADDRESS": "Μη έγκυρη διεύθυνση",
  "next.webhooks.failure.MESSAGE_TOO_LONG": "Πολύ μεγάλο μήνυμα",
  "next.webhooks.failure.SECRET_SEALED":
    "Το αποθηκευμένο μυστικό δεν διαβάζεται",
  "next.webhooks.failure.QUEUE_FULL": "Πάρα πολλές παραδόσεις σε αναμονή",
  "next.webhooks.failure.EXPIRED": "Δεν παραδόθηκε εγκαίρως",
  "next.webhooks.failure.INTERNAL": "Δεν ήταν δυνατή η σύνταξη του μηνύματος",
  "next.webhooks.template.TOO_LONG": "Το πρότυπο ξεπερνά τα {{limit}} byte.",
  "next.webhooks.template.TOO_MANY_TOKENS":
    "Το πρότυπο έχει περισσότερα από {{limit}} στοιχεία.",
  "next.webhooks.template.TOO_MANY_FILTERS":
    "Αυτό το στοιχείο έχει περισσότερα από {{limit}} φίλτρα.",
  "next.webhooks.template.UNMATCHED_OPEN": "Αυτό το άγκιστρο δεν κλείνει.",
  "next.webhooks.template.UNMATCHED_CLOSE":
    "Αυτό το άγκιστρο δεν κλείνει τίποτα.",
  "next.webhooks.template.EMPTY_NAME": "Λείπει το όνομα του στοιχείου.",
  "next.webhooks.template.BAD_PADDING": "Η συμπλήρωση δεν είναι αριθμός.",
  "next.webhooks.template.PADDING_TOO_WIDE":
    "Η συμπλήρωση ξεπερνά το {{limit}}.",
  "next.webhooks.template.UNKNOWN_FILTER": "Άγνωστο φίλτρο.",
  "next.webhooks.template.BAD_FILTER_ARGUMENT":
    "Η τιμή για το {{filter}} δεν είναι έγκυρη.",
  "next.webhooks.template.FILTER_ARGUMENT_TOO_LARGE":
    "Το {{filter}} δέχεται το πολύ {{limit}}.",
  "next.webhooks.template.JSON_LIST_NOT_LAST":
    "Το json_list πρέπει να είναι το τελευταίο φίλτρο.",
  "next.webhooks.template.BAD_GUARD":
    "Η προαιρετική ομάδα χρειάζεται όνομα στοιχείου πριν από την άνω και κάτω τελεία.",
  "next.webhooks.template.NESTED_GROUP":
    "Μια προαιρετική ομάδα δεν μπορεί να περιέχει άλλη.",
  "next.webhooks.template.GROUP_ALTERNATIVE":
    "Μια προαιρετική ομάδα δεν μπορεί να έχει εναλλακτική.",
  "next.webhooks.template.UNKNOWN_NAME": "Άγνωστο στοιχείο: {{name}}",
  "next.webhooks.template.PADDING_ON_LIST":
    "Μια λίστα δεν μπορεί να συμπληρωθεί.",
  "next.webhooks.template.LIST_FILTER_ON_TEXT":
    "Το {{filter}} λειτουργεί μόνο σε λίστες.",
  "next.webhooks.template.JSON_LIST_OUTSIDE_JSON":
    "Το json_list λειτουργεί μόνο σε JSON.",
  "next.webhooks.header.EMPTY_NAME": "Εισαγάγετε όνομα κεφαλίδας.",
  "next.webhooks.header.NAME_TOO_LONG":
    "Το όνομα της κεφαλίδας ξεπερνά τα {{limit}} byte.",
  "next.webhooks.header.NAME_LINE_BREAK":
    "Το όνομα της κεφαλίδας περιέχει αλλαγή γραμμής.",
  "next.webhooks.header.NAME_NOT_TOKEN":
    "Το όνομα της κεφαλίδας περιέχει χαρακτήρα που δεν επιτρέπεται.",
  "next.webhooks.header.SET_BY_SENDER": "Το Weaver ορίζει αυτήν την κεφαλίδα.",
  "next.webhooks.header.VALUE_TOO_LONG":
    "Η τιμή της κεφαλίδας ξεπερνά τα {{limit}} byte.",
  "next.webhooks.header.VALUE_LINE_BREAK":
    "Η τιμή της κεφαλίδας περιέχει αλλαγή γραμμής.",
  "next.webhooks.header.VALUE_NOT_VISIBLE_ASCII":
    "Η τιμή της κεφαλίδας περιέχει χαρακτήρα που δεν επιτρέπεται.",
  "next.webhooks.header.DUPLICATE": "Αυτή η κεφαλίδα αναφέρεται δύο φορές.",
  "next.webhooks.header.TOO_MANY":
    "Ένα webhook μπορεί να έχει το πολύ {{limit}} κεφαλίδες.",
  "next.webhooks.header.VALUE_MISSING": "Εισαγάγετε τιμή κεφαλίδας.",
  "next.refusal.FEED_ROUTE_IN_USE":
    "Το webhook {{webhook}} χρησιμοποιεί τη διαδρομή αυτής της ροής.",
  "next.refusal.WEBHOOK_NOT_FOUND": "Αυτό το webhook δεν υπάρχει πλέον.",
  "next.refusal.WEBHOOK_LIMIT_REACHED":
    "Μπορούν να υπάρχουν το πολύ {{limit}} webhook.",
  "next.refusal.WEBHOOK_NAME_REQUIRED": "Εισαγάγετε ένα όνομα.",
  "next.refusal.WEBHOOK_NAME_LENGTH":
    "Το όνομα ξεπερνά τους {{limit}} χαρακτήρες.",
  "next.refusal.WEBHOOK_NO_EVENTS": "Επιλέξτε τουλάχιστον ένα συμβάν.",
  "next.refusal.WEBHOOK_EVENT_NOT_OFFERED":
    "Το Weaver δεν ενεργοποιεί ποτέ το συμβάν {{event}}.",
  "next.refusal.WEBHOOK_ROUTE_UNKNOWN": "Αυτή η διαδρομή δεν υπάρχει πλέον.",
  "next.refusal.WEBHOOK_TEMPLATE_INVALID": "Το πρότυπο δεν είναι έγκυρο.",
  "next.refusal.WEBHOOK_ADDRESS_INVALID":
    "Εισαγάγετε μια έγκυρη διεύθυνση HTTP ή HTTPS.",
  "next.refusal.WEBHOOK_HEADER_INVALID": "Μια κεφαλίδα δεν είναι έγκυρη.",
  "next.refusal.WEBHOOK_USERNAME_INVALID":
    "Το όνομα χρήστη δεν μπορεί να περιέχει άνω και κάτω τελεία ή χαρακτήρα ελέγχου.",
  "next.refusal.WEBHOOK_BASIC_LENGTH":
    "Το όνομα χρήστη ή ο κωδικός ξεπερνά τα {{limit}} byte.",
  "next.refusal.WEBHOOK_SECRET_LENGTH":
    "Το μυστικό υπογραφής πρέπει να έχει από {{minimum}} έως {{maximum}} byte μετά την αποκωδικοποίηση από base64.",
  "next.refusal.WEBHOOK_SECRET_NOT_BASE64":
    "Γράψτε το μυστικό υπογραφής σε base64, με ή χωρίς whsec_ μπροστά.",
  "next.refusal.WEBHOOK_KEY_NOT_KEPT":
    "Τα webhook δεν αποθηκεύονται όσο το κλειδί κρυπτογράφησης υπάρχει μόνο στη μνήμη. Ρυθμίστε έναν χώρο κλειδιών ή ορίστε το WEAVER_ENCRYPTION_KEY.",
  "next.oidc.reason.unknown": "Η σύνδεση απέτυχε.",
  "next.oauth.apps": "Συνδεδεμένες εφαρμογές",
  "next.oauth.empty": "Δεν υπάρχουν συνδεδεμένες εφαρμογές.",
  "next.oauth.host": "Κεντρικός υπολογιστής",
  "next.oauth.linked": "Συνδέθηκε",
  "next.oauth.access": "Επίπεδο πρόσβασης",
  "next.oauth.revokeTitle": "Ανάκληση εφαρμογής",
  "next.oauth.revokeBody":
    "Η εφαρμογή {{name}} θα χάσει την πρόσβαση στο Weaver.",
  "next.oauth.allow": "Να επιτραπεί",
  "next.oauth.deny": "Απόρριψη",
  "next.oauth.unknownApp":
    "Αυτή η εφαρμογή δεν είναι καταχωρισμένη στο Weaver.",
  "next.oauth.addressMismatch":
    "Η διεύθυνση επιστροφής της εφαρμογής δεν είναι καταχωρισμένη.",
  "next.oauth.failed": "Το Weaver δεν μπόρεσε να απαντήσει στην εφαρμογή.",
  "next.oidc.title": "Ενιαία σύνδεση",
  "next.oidc.on": "Ενεργό",
  "next.oidc.off": "Ανενεργό",
  "next.oidc.provider": "Πάροχος",
  "next.oidc.setUp": "Ρύθμιση παρόχου",
  "next.oidc.edit": "Επεξεργασία παρόχου",
  "next.oidc.remove": "Αφαίρεση παρόχου",
  "next.oidc.removeBody":
    "Αφαίρεση του παρόχου {{name}}; Όσοι συνδέθηκαν με αυτόν θα αποσυνδεθούν.",
  "next.oidc.account": "Επιτρεπόμενος λογαριασμός",
  "next.oidc.useMyAccount": "Χρήση του λογαριασμού μου",
  "next.oidc.callbackAddress": "Διεύθυνση επιστροφής",
  "next.oidc.logoutAddress": "Διεύθυνση αποσύνδεσης από τον πάροχο",
  "next.oidc.copyAddress": "Αντιγραφή διεύθυνσης",
  "next.oidc.enabled": "Να επιτρέπεται η σύνδεση με αυτόν τον πάροχο",
  "next.oidc.displayName": "Όνομα",
  "next.oidc.issuer": "Εκδότης",
  "next.oidc.clientId": "Αναγνωριστικό πελάτη",
  "next.oidc.clientSecret": "Μυστικό πελάτη",
  "next.oidc.saved": "Αποθηκεύτηκε",
  "next.oidc.caCertificate": "Πιστοποιητικό CA",
  "next.oidc.caRemove": "Αφαίρεση αποθηκευμένου πιστοποιητικού",
  "next.oidc.extraScopes": "Πρόσθετα scopes",
  "next.oidc.access": "Ποιος μπορεί να συνδεθεί",
  "next.oidc.requiredGroup": "Απαιτούμενη ομάδα",
  "next.oidc.groupsClaim": "Claim ομάδων",
  "next.oidc.providerOnly": "Απενεργοποίηση σύνδεσης με κωδικό",
  "next.oidc.test": "Δοκιμή παρόχου",
  "next.oidc.testing": "Δοκιμή…",
  "next.oidc.testOk": "Ο πάροχος λειτουργεί.",
  "next.login.withProvider": "Σύνδεση με {{name}}",
  "next.login.passwordOff": "Η σύνδεση με κωδικό είναι απενεργοποιημένη.",
  "next.login.code": "Κωδικός μίας χρήσης",
  "next.login.recoveryCode": "Κωδικός ανάκτησης",
  "next.login.useRecovery": "Χρήση κωδικού ανάκτησης",
  "next.login.useCode": "Χρήση κωδικού μίας χρήσης",
  "next.login.codeInvalid": "Ο κωδικός δεν είναι έγκυρος.",
  "next.login.withPasskey": "Σύνδεση με κλειδί πρόσβασης",
  "next.login.passkeyRefused": "Το κλειδί πρόσβασης δεν έγινε δεκτό.",
  "next.codes.title": "Κωδικοί μίας χρήσης",
  "next.codes.turnOn": "Ενεργοποίηση",
  "next.codes.authenticator": "Εφαρμογή ελέγχου ταυτότητας",
  "next.codes.secret": "Μυστικό κλειδί",
  "next.codes.qr": "Κωδικός QR",
  "next.codes.recovery": "Κωδικοί ανάκτησης",
  "next.codes.left": "Απομένουν {{count}}",
  "next.codes.regenerate": "Νέοι κωδικοί ανάκτησης",
  "next.codes.regenerateBody":
    "Οι τρέχοντες κωδικοί ανάκτησης θα πάψουν να λειτουργούν.",
  "next.codes.turnOffBody": "Η σύνδεση θα ζητά μόνο τον κωδικό πρόσβασης.",
  "next.passkeys.title": "Κλειδιά πρόσβασης",
  "next.passkeys.empty": "Δεν υπάρχουν κλειδιά πρόσβασης.",
  "next.passkeys.add": "Προσθήκη κλειδιού πρόσβασης",
  "next.passkeys.added": "Προστέθηκε",
  "next.passkeys.renameTitle": "Μετονομασία κλειδιού πρόσβασης",
  "next.passkeys.removeTitle": "Αφαίρεση κλειδιού πρόσβασης",
  "next.passkeys.removeBody": "Το {{name}} δεν θα μπορεί πλέον να συνδέεται.",
  "next.passkeys.duplicate": "Αυτό το κλειδί πρόσβασης έχει ήδη προστεθεί.",
  "next.passkeys.notUsed": "Το αίτημα κλειδιού πρόσβασης δεν ολοκληρώθηκε.",
  "next.networking.signInProvider": "Πάροχος σύνδεσης",
  "next.oidc.reason.SIGN_IN_NOT_AVAILABLE":
    "Η ενιαία σύνδεση είναι απενεργοποιημένη.",
  "next.oidc.reason.SIGN_IN_REQUEST_REFUSED":
    "Η σύνδεση ξεκίνησε από άλλον ιστότοπο.",
  "next.oidc.reason.SIGN_IN_EXPIRED": "Η σύνδεση έληξε. Δοκιμάστε ξανά.",
  "next.oidc.reason.SIGN_IN_PROVIDER_CHANGED":
    "Οι ρυθμίσεις του παρόχου άλλαξαν κατά τη σύνδεση. Δοκιμάστε ξανά.",
  "next.oidc.reason.SIGN_IN_ACCOUNT_NOT_ALLOWED":
    "Αυτός ο λογαριασμός δεν επιτρέπεται να συνδεθεί.",
  "next.oidc.reason.SIGN_IN_GROUP_REQUIRED":
    "Αυτός ο λογαριασμός δεν ανήκει στην απαιτούμενη ομάδα.",
  "next.oidc.reason.SIGN_IN_GROUPS_MISSING":
    "Ο πάροχος δεν έστειλε ομάδες για αυτόν τον λογαριασμό.",
  "next.oidc.reason.SIGN_IN_GROUPS_MALFORMED":
    "Ο πάροχος έστειλε τις ομάδες σε μορφή που το Weaver δεν μπορεί να διαβάσει.",
  "next.oidc.reason.SIGN_IN_GROUPS_TOO_MANY":
    "Ο πάροχος έστειλε πάρα πολλές ομάδες.",
  "next.oidc.reason.SIGN_IN_REAUTH_REQUIRED":
    "Επιβεβαιώστε τον κωδικό σας και δοκιμάστε ξανά.",
  "next.oidc.reason.SIGN_IN_SESSION_ENDED":
    "Η συνεδρία σας έληξε πριν συνδεθεί ο λογαριασμός με το Weaver.",
  "next.oidc.reason.SIGN_IN_RATE_LIMITED":
    "Πάρα πολλές προσπάθειες. Δοκιμάστε ξανά αργότερα.",
  "next.oidc.reason.SIGN_IN_FAILED":
    "Το Weaver δεν μπόρεσε να ολοκληρώσει τη σύνδεση.",
  "next.oidc.reason.OIDC_NAME_INVALID": "Εισαγάγετε όνομα έως 64 χαρακτήρων.",
  "next.oidc.reason.OIDC_SETTING_TOO_LONG": "Μια ρύθμιση είναι πολύ μεγάλη.",
  "next.oidc.reason.OIDC_GATE_REQUIRED":
    "Εισαγάγετε απαιτούμενη ομάδα ή επιτρεπόμενο λογαριασμό.",
  "next.oidc.reason.OIDC_SESSION_REQUIRED":
    "Συνδεθείτε με τον πάροχο πριν απενεργοποιήσετε τον κωδικό.",
  "next.oidc.reason.OIDC_ISSUER_INVALID":
    "Ο εκδότης δεν είναι έγκυρη διεύθυνση HTTPS.",
  "next.oidc.reason.OAUTH_CLIENT_ID_INVALID":
    "Το αναγνωριστικό πελάτη δεν είναι έγκυρο.",
  "next.oidc.reason.OAUTH_CLIENT_SECRET_INVALID":
    "Το μυστικό πελάτη λείπει ή δεν είναι έγκυρο.",
  "next.oidc.reason.OAUTH_REDIRECT_URI_INVALID":
    "Η διεύθυνση επιστροφής δεν είναι έγκυρη.",
  "next.oidc.reason.OAUTH_SCOPE_INVALID": "Ένα scope δεν είναι έγκυρο.",
  "next.oidc.reason.OIDC_GROUPS_CLAIM_NAME_INVALID":
    "Το claim ομάδων δεν είναι έγκυρο.",
  "next.oidc.reason.OAUTH_CA_CERTIFICATE_INVALID":
    "Δεν είναι δυνατή η ανάγνωση του πιστοποιητικού CA.",
  "next.oidc.reason.OAUTH_PROVIDER_UNREACHABLE":
    "Δεν είναι δυνατή η πρόσβαση στον πάροχο.",
  "next.oidc.reason.OAUTH_PROVIDER_TIMEOUT": "Ο πάροχος δεν απάντησε εγκαίρως.",
  "next.oidc.reason.OAUTH_PROVIDER_TLS":
    "Το πιστοποιητικό του παρόχου δεν είναι αξιόπιστο.",
  "next.oidc.reason.OAUTH_PROVIDER_ADDRESS_REFUSED":
    "Η διεύθυνση του παρόχου δεν επιτρέπεται.",
  "next.oidc.reason.OAUTH_PROVIDER_UNAVAILABLE":
    "Ο πάροχος δεν είναι διαθέσιμος.",
  "next.oidc.reason.OAUTH_PROVIDER_HTTP_STATUS":
    "Ο πάροχος απάντησε με σφάλμα.",
  "next.oidc.reason.OAUTH_RESPONSE_TOO_LARGE":
    "Η απάντηση του παρόχου είναι πολύ μεγάλη.",
  "next.oidc.reason.OAUTH_RESPONSE_MALFORMED":
    "Δεν είναι δυνατή η ανάγνωση της απάντησης του παρόχου.",
  "next.oidc.reason.OIDC_DISCOVERY_INVALID":
    "Το έγγραφο discovery του παρόχου δεν είναι έγκυρο.",
  "next.oidc.reason.OIDC_DISCOVERY_ISSUER_MISMATCH":
    "Ο πάροχος δηλώνει διαφορετικό εκδότη.",
  "next.oidc.reason.OIDC_DISCOVERY_UNSUPPORTED":
    "Από τον πάροχο λείπει μια λειτουργία που χρειάζεται το Weaver.",
  "next.oidc.reason.OIDC_JWKS_INVALID":
    "Τα κλειδιά υπογραφής του παρόχου δεν είναι έγκυρα.",
  "next.oidc.reason.OIDC_KEY_UNKNOWN": "Ο πάροχος υπέγραψε με άγνωστο κλειδί.",
  "next.oidc.reason.OAUTH_CALLBACK_MALFORMED":
    "Η επιστροφή από τον πάροχο δεν είναι έγκυρη.",
  "next.oidc.reason.OAUTH_STATE_MISMATCH":
    "Η σύνδεση δεν ανήκει σε αυτό το πρόγραμμα περιήγησης. Δοκιμάστε ξανά.",
  "next.oidc.reason.OAUTH_ISS_PARAMETER_MISSING":
    "Η επιστροφή από τον πάροχο δεν αναφέρει τον εκδότη.",
  "next.oidc.reason.OAUTH_ISS_PARAMETER_MISMATCH":
    "Η επιστροφή ήρθε από διαφορετικό εκδότη.",
  "next.oidc.reason.OAUTH_AUTHORIZATION_REFUSED":
    "Ο πάροχος αρνήθηκε τη σύνδεση.",
  "next.oidc.reason.OAUTH_TOKEN_REQUEST_REFUSED":
    "Ο πάροχος απέρριψε τον πελάτη. Ελέγξτε το αναγνωριστικό και το μυστικό πελάτη.",
  "next.oidc.reason.OAUTH_TOKEN_RESPONSE_INVALID":
    "Η απάντηση token του παρόχου δεν είναι έγκυρη.",
  "next.oidc.reason.OIDC_TOKEN_MALFORMED":
    "Δεν είναι δυνατή η ανάγνωση του token του παρόχου.",
  "next.oidc.reason.OIDC_TOKEN_HEADER_UNSUPPORTED":
    "Το token του παρόχου έχει κεφαλίδα που δεν υποστηρίζεται.",
  "next.oidc.reason.OIDC_TOKEN_TYPE_REJECTED":
    "Ο πάροχος έστειλε λάθος τύπο token.",
  "next.oidc.reason.OIDC_TOKEN_ALGORITHM_REJECTED":
    "Το token του παρόχου χρησιμοποιεί αλγόριθμο που δεν επιτρέπεται.",
  "next.oidc.reason.OIDC_TOKEN_SIGNATURE_INVALID":
    "Το token του παρόχου έχει μη έγκυρη υπογραφή.",
  "next.oidc.reason.OIDC_TOKEN_ISSUER_MISMATCH":
    "Το token του παρόχου αναφέρει διαφορετικό εκδότη.",
  "next.oidc.reason.OIDC_TOKEN_AUDIENCE_MISMATCH":
    "Το token του παρόχου προορίζεται για άλλη εφαρμογή.",
  "next.oidc.reason.OIDC_TOKEN_AZP_MISMATCH":
    "Το token του παρόχου εκδόθηκε για άλλη εφαρμογή.",
  "next.oidc.reason.OIDC_TOKEN_EXPIRED":
    "Το token του παρόχου έληξε. Ελέγξτε και τα δύο ρολόγια.",
  "next.oidc.reason.OIDC_TOKEN_NOT_YET_VALID":
    "Το token του παρόχου δεν ισχύει ακόμη. Ελέγξτε και τα δύο ρολόγια.",
  "next.oidc.reason.OIDC_TOKEN_TOO_OLD":
    "Το token του παρόχου είναι πολύ παλιό. Ελέγξτε και τα δύο ρολόγια.",
  "next.oidc.reason.OIDC_TOKEN_CLAIM_MISSING":
    "Από το token του παρόχου λείπει ένα απαιτούμενο claim.",
  "next.oidc.reason.OIDC_TOKEN_CLAIM_INVALID":
    "Το token του παρόχου έχει ένα μη έγκυρο claim.",
  "next.oidc.reason.OIDC_NONCE_MISMATCH":
    "Το token του παρόχου ανήκει σε άλλη σύνδεση. Δοκιμάστε ξανά.",
  "next.oidc.reason.OIDC_AT_HASH_MISMATCH":
    "Τα tokens του παρόχου δεν ταιριάζουν μεταξύ τους.",
  "next.oidc.reason.OIDC_USERINFO_SUBJECT_MISMATCH":
    "Τα στοιχεία χρήστη του παρόχου ανήκουν σε άλλον λογαριασμό.",
  "next.oidc.reason.OIDC_USERINFO_FORMAT_UNSUPPORTED":
    "Τα στοιχεία χρήστη του παρόχου έχουν μορφή που δεν υποστηρίζεται.",
  "next.oidc.reason.OAUTH_RANDOM_UNAVAILABLE":
    "Το Weaver δεν μπόρεσε να δημιουργήσει ασφαλή σύνδεση.",
  "next.settings.panel.devices": "Συσκευές και εφαρμογές",
  "next.devices.allow": "Να επιτρέπονται άλλες συσκευές",
  "next.devices.app": "Εφαρμογή · {{access}}",
  "next.devices.scope.read": "Ανάγνωση",
  "next.devices.scope.control": "Έλεγχος",
  "next.devices.scope.admin": "Διαχείριση",
  "next.devices.address": "Διεύθυνση",
  "next.devices.newCode": "Νέος κωδικός σε {{time}}",
  "next.devices.timeLeft": "Χρόνος που απομένει για αυτόν τον κωδικό",
  "next.devices.qr": "Κωδικός σύζευξης ως κωδικός QR",
  "next.devices.noNetwork": "Δεν υπάρχει δίκτυο",
  "next.devices.failed": "Δεν πέτυχε. Δοκιμάστε ξανά.",
  "next.devices.restartFailed":
    "Το Weaver δεν επανεκκινήθηκε. Η αλλαγή ισχύει από την επόμενη εκκίνηση.",
  "next.devices.platform.androidPhone": "Τηλέφωνο Android",
  "next.devices.platform.androidTablet": "Tablet Android",
  "next.devices.platform.windows": "Υπολογιστής Windows",
  "next.devices.platform.linux": "Υπολογιστής Linux",
  "next.devices.platform.other": "Άλλη συσκευή",
  "next.pair.code": "Κωδικός",
  "next.pair.submit": "Σύζευξη",
  "next.pair.wrong": "Λάθος κωδικός",
  "next.pair.paused": "Η σύζευξη είναι σε παύση · {{time}}",
  "next.pair.closed": "Δεν εμφανίζεται κωδικός στην τηλεόραση.",
  "next.pair.off": "Δεν επιτρέπονται άλλες συσκευές.",
  "next.pair.full": "Έχουν συζευχθεί πάρα πολλές συσκευές.",
  "next.pair.failed": "Η σύζευξη απέτυχε. Δοκιμάστε ξανά.",
  "next.devices.platform.iphone": "iPhone",
  "next.devices.platform.ipad": "iPad",
  "next.devices.platform.mac": "Mac",

  // SMB shares
  "next.shares.smbShare": "Κοινόχρηστος φάκελος SMB",
  "next.shares.add": "Προσθήκη κοινόχρηστου φακέλου",
  "next.shares.remove": "Αφαίρεση κοινόχρηστου φακέλου",
  "next.shares.removeBody": "Αφαίρεση του {{name}};",
  "next.shares.empty": "Κανένας κοινόχρηστος φάκελος SMB",
  "next.shares.share": "Κοινόχρηστος φάκελος",
  "next.shares.encryption": "Απαίτηση κρυπτογράφησης",
  "next.shares.verify": "Επαλήθευση μεταφορτώσεων",
  "next.shares.domain": "Τομέας",
  "next.shares.findServers": "Εύρεση διακομιστών",
  "next.shares.chooseShare": "Επιλογή κοινόχρηστου φακέλου",
  "next.shares.searching": "Αναζήτηση…",
  "next.shares.noServers": "Δεν βρέθηκαν διακομιστές",
  "next.shares.noShares": "Δεν βρέθηκαν κοινόχρηστοι φάκελοι",
  "next.shares.saved": "Αποθηκευμένοι",
  "next.shares.onNetwork": "Στο δίκτυό σας",
  "next.shares.searchingMark": "Αναζήτηση",
  "next.shares.enterAddress": "Εισαγωγή διεύθυνσης",
  "next.shares.shares": "Κοινόχρηστοι φάκελοι",
  "next.shares.signedIn": "Συνδεδεμένος",
  "next.shares.signInRefused": "Η σύνδεση απορρίφθηκε",
  "next.shares.sendTo": "Αποστολή σε",
  "next.shares.dropped": "{{count}} ακόμη δεν εμφανίζονται",
  "next.shares.room": "{{free}} ελεύθερα από {{total}}",
  "next.shares.outcome.OK": "Ο κοινόχρηστος φάκελος απάντησε",
  "next.shares.outcome.ROUTE_DOWN": "Η διαδρομή είναι εκτός λειτουργίας",
  "next.shares.outcome.ROUTE_CANNOT_DISCOVER":
    "Η διαδρομή περνά από διακομιστή μεσολάβησης, ο οποίος δεν μπορεί να ψάξει στο τοπικό δίκτυο",
  "next.shares.outcome.SOCKET_REFUSED":
    "Το σύστημα αρνήθηκε socket στην αναζήτηση",
  "next.shares.outcome.SHARE_UNREACHABLE": "Ο διακομιστής δεν απαντά",
  "next.shares.outcome.SHARE_FULL": "Ο κοινόχρηστος φάκελος είναι γεμάτος",
  "next.shares.outcome.QUOTA_FULL": "Το όριο του λογαριασμού εξαντλήθηκε",
  "next.shares.outcome.SHARE_BUSY":
    "Ο κοινόχρηστος φάκελος είναι απασχολημένος",
  "next.shares.outcome.SIGN_IN_REFUSED": "Ο διακομιστής απέρριψε τη σύνδεση",
  "next.shares.outcome.SESSION_REFUSED": "Ο διακομιστής απέρριψε τη συνεδρία",
  "next.shares.outcome.ACCESS_DENIED":
    "Ο λογαριασμός δεν επιτρέπεται να χρησιμοποιήσει τον κοινόχρηστο φάκελο",
  "next.shares.outcome.WRITE_REFUSED":
    "Ο λογαριασμός δεν επιτρέπεται να γράψει στον κοινόχρηστο φάκελο",
  "next.shares.outcome.ENCRYPTION_UNAVAILABLE":
    "Ο διακομιστής δεν προσφέρει κρυπτογράφηση",
  "next.shares.outcome.ENCRYPTION_REQUIRED":
    "Ο διακομιστής απαιτεί κρυπτογράφηση, για την οποία χρειάζεται λογαριασμός",
  "next.shares.outcome.SHARE_NOT_FOUND":
    "Ο διακομιστής δεν έχει τέτοιον κοινόχρηστο φάκελο",
  "next.shares.outcome.TAMPERED":
    "Οι απαντήσεις του διακομιστή δεν περνούν τον έλεγχο υπογραφής",
  "next.shares.outcome.PROTOCOL_ERROR":
    "Ο διακομιστής παραβίασε το πρωτόκολλο SMB",
  "next.shares.failure.ACCESS_DENIED_PATH":
    "Ο διακομιστής αρνήθηκε την πρόσβαση στο {{path}}",
  "next.shares.failure.SHARE_GONE":
    "Η κατηγορία δεν στέλνει πλέον σε αυτόν τον κοινόχρηστο φάκελο",
  "next.shares.failure.NAME_INVALID":
    "Ο κοινόχρηστος φάκελος δεν δέχεται το όνομα",
  "next.shares.failure.VERIFY_FAILED":
    "Το αρχείο στον κοινόχρηστο φάκελο διαφέρει από της εργασίας",
  "next.shares.failure.LOCAL_READ":
    "Δεν ήταν δυνατή η ανάγνωση αρχείου στον υπολογιστή του Weaver",
  "next.shares.failure.UNEXPECTED_STATUS":
    "Ο διακομιστής έδωσε απρόσμενη απάντηση",
  "next.shares.failure.MISSING_ON_SHARE":
    "Λείπει αρχείο ή φάκελος από τον κοινόχρηστο φάκελο",
  "next.shares.failure.ALREADY_EXISTS":
    "Άλλο αρχείο στον κοινόχρηστο φάκελο έχει το όνομα",
  "next.shares.failure.NOT_A_DIRECTORY":
    "Στον κοινόχρηστο φάκελο υπάρχει αρχείο στη θέση φακέλου",
  "next.shares.failure.IS_A_DIRECTORY":
    "Στον κοινόχρηστο φάκελο υπάρχει φάκελος στη θέση αρχείου",
  "next.shares.failure.DIRECTORY_NOT_EMPTY":
    "Ένας φάκελος στον κοινόχρηστο φάκελο δεν είναι κενός",
  "next.shares.failure.LINKS_UNSUPPORTED":
    "Ο διακομιστής δεν υποστηρίζει σκληρούς συνδέσμους",
  "next.shares.failure.COPY_UNSUPPORTED":
    "Ο διακομιστής δεν υποστηρίζει αντιγραφή αρχείων",
  "next.shares.failure.DIFFERENT_SHARE":
    "Οι διαδρομές βρίσκονται σε διαφορετικούς τόμους",
  "next.shares.failure.TOO_LARGE":
    "Το αρχείο είναι πολύ μεγάλο για τον διακομιστή",
  "next.shares.failure.RESUME_REFUSED":
    "Η μεταφόρτωση δεν μπορεί να συνεχιστεί",
  "next.shares.failure.CHECKPOINT_UNREADABLE":
    "Η αποθηκευμένη θέση της μεταφόρτωσης δεν διαβάζεται",
  "next.shares.failure.IS_A_LINK":
    "Στον κοινόχρηστο φάκελο υπάρχει σύνδεσμος στη θέση αρχείου",
  "next.shares.failure.SHORT_WRITE":
    "Ο διακομιστής έγραψε λιγότερα από όσα έλαβε",
  "next.shares.failure.FLUSH_UNSUPPORTED":
    "Ο διακομιστής δεν υποστηρίζει την άμεση εγγραφή αρχείων στον δίσκο",
  "next.shares.failure.SPARSE_UNSUPPORTED":
    "Ο κοινόχρηστος φάκελος δεν υποστηρίζει αραιά αρχεία",
  "next.shares.failure.RESERVE_UNSUPPORTED":
    "Ο διακομιστής δεν υποστηρίζει δέσμευση χώρου",
  "next.refusal.NAME_TAKEN": "Το όνομα χρησιμοποιείται ήδη.",
  "next.refusal.SMB_SHARE_NAME_REQUIRED": "Εισαγάγετε όνομα.",
  "next.refusal.SMB_SHARE_HOST_REQUIRED": "Εισαγάγετε διακομιστή.",
  "next.refusal.SMB_SHARE_HOST_INVALID":
    "Εισαγάγετε μόνο το όνομα ή τη διεύθυνση του διακομιστή.",
  "next.refusal.SMB_SHARE_PORT_INVALID":
    "Η θύρα πρέπει να είναι από 1 έως 65535.",
  "next.refusal.SMB_SHARE_SHARE_REQUIRED": "Εισαγάγετε κοινόχρηστο φάκελο.",
  "next.refusal.SMB_SHARE_SHARE_INVALID":
    "Το όνομα του κοινόχρηστου φακέλου δεν μπορεί να έχει κάθετο.",
  "next.refusal.SMB_SHARE_USERNAME_REQUIRED": "Εισαγάγετε όνομα χρήστη.",
  "next.refusal.SMB_SHARE_NOT_FOUND":
    "Ο κοινόχρηστος φάκελος δεν υπάρχει πλέον.",
  "next.refusal.SMB_SHARE_IN_USE":
    "Η κατηγορία {{category}} στέλνει τις εργασίες της σε αυτόν τον κοινόχρηστο φάκελο.",
  "next.refusal.SMB_SHARE_PASSWORD_NOT_SAVED":
    "Δεν ήταν δυνατή η αποθήκευση του κωδικού πρόσβασης.",
  "next.refusal.SMB_SHARE_PASSWORD_UNREADABLE":
    "Δεν ήταν δυνατή η ανάγνωση του αποθηκευμένου κωδικού πρόσβασης.",
  "next.refusal.SMB_SHARE_FOLDER_INVALID":
    "Ο φάκελος στον κοινόχρηστο φάκελο δεν είναι έγκυρος.",
  "next.refusal.SMB_SHARE_HOST_AMBIGUOUS":
    "Επιλέξτε αποθηκευμένο κοινόχρηστο φάκελο ή διακομιστή, όχι και τα δύο.",
};
