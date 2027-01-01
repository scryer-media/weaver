// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The `data-testid`s of the shared controls, the shell and the settings pages.
 *
 * An ID names the part an element plays, never what it says: a wording change
 * must not move one. Keyed builders take the product's own key for the record,
 * field, block or option (a settings block id, a field id, a row id, an option
 * value), never its caption.
 *
 * The end-to-end suite keeps a copy of everything between the markers in its
 * own package, and a check that the two stay equal.
 */

// testids:begin
/** The shared controls, dialogs, settings framework and shell. */
export const testIds = {
  // The settings framework: one block, its fields and its rows.
  section: (blockId: string) => `section-${blockId}`,
  field: (fieldId: string) => `field-${fieldId}`,
  row: (blockId: string, rowId: string) => `row-${blockId}-${rowId}`,
  rowPrefix: (blockId: string) => `row-${blockId}-`,
  rowGroup: (blockId: string, groupId: string) => `group-${blockId}-${groupId}`,
  tableAdd: (blockId: string) => `add-${blockId}`,
  tableAction: (blockId: string) => `action-${blockId}`,
  tableEmpty: (blockId: string) => `empty-${blockId}`,
  sectionNote: (blockId: string) => `note-${blockId}`,
  /** A settings field's help line, by the field id. */
  fieldHelp: (fieldId: string) => `help-${fieldId}`,
  fieldWarning: (fieldId: string) => `warning-${fieldId}`,
  /** At phone width, the row that opens a field's sheet. */
  fieldRow: (fieldId: string) => `field-row-${fieldId}`,
  /** The number of a settings field whose control is a value beside its switch or its state, by the field id. */
  fieldValue: (fieldId: string) => `field-${fieldId}-value`,
  /** A history row, keyed by the job's id. */
  historyRow: (jobId: string | number) => `history-row-${jobId}`,
  historyRowPrefix: "history-row-",
  /** A tab of the tab bar `ownerId`, by the tab's id, and the count beside it. */
  tab: (ownerId: string, tabId: string) => `${ownerId}-tab-${tabId}`,
  tabCount: (ownerId: string, tabId: string) => `${ownerId}-count-${tabId}`,
  // The pagination bar under a paged list.
  paginationRange: "pagination-range",
  paginationPrevious: "pagination-previous",
  paginationNext: "pagination-next",
  paginationPageSize: "pagination-page-size",

  // A control's own parts, keyed by the control's ID.
  menu: (ownerId: string) => `${ownerId}-menu`,
  option: (ownerId: string, value: string) => `${ownerId}-option-${value}`,
  /** A further line said of an option. */
  optionNote: (ownerId: string, value: string) => `${ownerId}-option-${value}-note`,
  /** A Select's trigger showing `value` as the current choice. */
  selected: (ownerId: string, value: string) => `${ownerId}-selected-${value}`,
  /** The minutes of a time on the TV, beside its hours. */
  minute: (ownerId: string) => `${ownerId}-minute`,
  browse: (ownerId: string) => `${ownerId}-browse`,

  // Dialogs and their footers.
  dialog: (dialogId: string) => `dialog-${dialogId}`,
  editorSave: "editor-save",
  editorCancel: "editor-cancel",
  editorDelete: "editor-delete",
  editorError: "editor-error",
  confirmAccept: "confirm-accept",
  confirmDismiss: "confirm-dismiss",
  confirmAlternative: "confirm-alternative",
  confirmOnceRemember: "confirm-once-remember",

  // The file and folder picker.
  pickerPath: "picker-path",
  pickerPathInput: "picker-path-input",
  pickerGo: "picker-go",
  pickerUse: "picker-use",
  pickerCancel: "picker-cancel",
  pickerEntry: (name: string) => `picker-entry-${name}`,

  // The shell around every screen.
  shellNav: "shell-nav",
  navLink: (screen: string) => `nav-${screen}`,
  shellOpenNavigation: "shell-open-navigation",
  shellSignOut: "shell-sign-out",
  shellFooter: "shell-footer",
  shellConnection: "shell-connection",
  shellStatus: "shell-status",
  /** The rail's three rates, shown while torrent things show. */
  shellThroughputRates: "shell-throughput-rates",
  /** The rail's provider list, which scrolls past four providers. */
  shellProviders: "shell-providers",
  /** The footer's connection dot, by the state it shows (connected, reconnecting, polling, limited). */
  shellConnectionState: (state: "connected" | "reconnecting" | "polling" | "limited") => `shell-connection-${state}`,
  /** Phone width: the bottom bar, its four links, Back, and the overflow sheet. */
  bottomNavBar: "bottom-nav",
  railNavBar: "rail-nav",
  railAdd: "rail-add",
  holdStrip: "hold-strip",
  bottomNav: (screen: "downloads" | "history" | "monitoring" | "more") => `bottom-nav-${screen}`,
  shellBack: "shell-back",
  shellOverflowOpen: "shell-overflow-open",
  shellOverflow: "shell-overflow",
  shellSnackbar: "shell-snackbar",
  /** The More screen's rows, by destination. */
  moreLink: (screen: string) => `more-${screen}`,

  // The queue's pause and resume control, in the Downloads top bar.
  queuePauseAll: "queue-pause-all",
  queueResumeAll: "queue-resume-all",
  queueResumeTimed: "queue-resume-timed",
  /** The Downloads list with no job in the queue at all. */
  queueEmpty: "queue-empty",
  /** At phone width, the top bar button that shows the queue's search. */
  queueSearchOpen: "queue-search-open",
} as const;

/** The settings screen and the pages the settings specs drive. */
export const settingsIds = {
  nav: "settings-nav",
  search: "settings-search",
  /** At phone width, the top bar button that shows the search field. */
  searchOpen: "settings-search-open",
  revert: "settings-revert",
  // The commit button carries the state it is in.
  save: "settings-save",
  saving: "settings-saving",
  saved: "settings-saved",
  // General: the desktop app's button that makes Weaver the default app.
  makeDefaultApp: "settings-make-default-app",

  // Sign-in and Security.
  loginSubmit: "login-submit",
  loginProvider: "login-provider",
  loginPasskey: "login-passkey",
  loginCode: "login-code",
  loginCodeKind: "login-code-kind",
  loginCodeCancel: "login-code-cancel",
  codesTurnOn: "security-codes-turn-on",
  codesTurnOff: "security-codes-turn-off",
  codesRegenerate: "security-codes-regenerate",
  codesQr: "security-codes-qr",
  codesSecret: "security-codes-secret",
  codesCode: "security-codes-code",
  codesRecovery: "security-codes-recovery",
  codesRecoveryCopy: "security-codes-recovery-copy",
  codesRecoveryDone: "security-codes-recovery-done",
  passkeyRename: (id: number) => `security-passkey-rename-${id}`,
  passkeyRemove: (id: number) => `security-passkey-remove-${id}`,
  oidcEdit: "security-oidc-edit",
  oidcRemove: "security-oidc-remove",
  oidcLink: "security-oidc-link",
  oidcTest: "security-oidc-test",
  oidcCopyCallback: "security-oidc-copy-callback",
  oidcCopyLogout: "security-oidc-copy-logout",
  loginSetup: "security-login-setup",
  loginOff: "security-login-off",
  passwordChange: "security-password-change",
  signOutEverywhere: "security-sign-out-everywhere",
  appRevoke: (grantId: number) => `security-app-revoke-${grantId}`,

  // Pairing another device with the Android app.
  pairCode: "pair-code",
  pairSubmit: "pair-submit",
  pairSignIn: "pair-sign-in",
  devicesAllow: "devices-allow",
  devicesRemove: "devices-remove",
  devicesAddress: "devices-address",
  devicesCode: "devices-code",
  devicesQr: "devices-qr",
  /** A paired device or a linked app, by its id. */
  devicesEntry: (kind: "device" | "app", id: number) => `devices-${kind}-${id}`,
  consentName: "oauth-consent-name",
  consentAllow: "oauth-consent-allow",
  consentDeny: "oauth-consent-deny",
  consentProblem: "oauth-consent-problem",
  keyScope: (scope: string) => `security-key-scope-${scope}`,
  keyRevoke: "security-key-revoke",
  keyCreatedValue: "security-key-created-value",
  keyCreatedDone: "security-key-created-done",

  // General.
  archivePasswordList: "archive-password-list",
  archivePasswordEdit: "archive-password-edit",
  archivePasswordClear: "archive-password-clear",
  profileUnconfirmed: "hardware-profile-unconfirmed",

  // Servers.
  providerEnabled: "provider-enabled",
  providerConnections: "provider-connections",
  providerTransport: (kind: "tls" | "plain") => `provider-transport-${kind}`,

  // SMB shares: the editor's checks and pickers.
  shareTest: "share-test",
  /** The line a test ends in; it carries its outcome in `data-outcome`. */
  shareTestResult: "share-test-result",
  shareFindServers: "share-find-servers",
  shareChoose: "share-choose",
  /** One server found, by its id in the search. */
  shareServer: (id: number) => `share-server-${id}`,
  /** One share of a server, by its name. */
  shareListed: (name: string) => `share-listed-${name}`,

  // Schedules.
  scheduleEnabled: "schedule-enabled",
  // Watch folder: the Scan now button and the last scan's report.
  watchScanNow: "watch-scan-now",
  watchFound: "watch-scan-found",
  watchQueued: "watch-scan-queued",
  /** One problem line of the last scan, by its tone (error, warn, muted). */
  watchProblem: (tone: string) => `watch-scan-problem-${tone}`,
  /** A proxy row's line naming the profile that finds its address, shown only when it is not System. */
  proxyDnsProfile: (proxyId: number) => `proxy-dns-profile-${proxyId}`,
  // RSS: a feed row's poll button and state cell, a rule's action cell, the seen list's clear button.
  /** Polls every feed. */
  rssPollAll: "rss-poll-all",
  rssFeedPoll: "rss-feed-poll",
  rssFeedState: "rss-feed-state",
  /** A rule's action cell, by the product's action value (ACCEPT, REJECT). */
  rssRuleAction: (action: string) => `rss-rule-action-${action}`,
  rssSeenClear: "rss-seen-clear",
  /** A count on a sync's report line, by what it counts (polled, new, queued, ignored). */
  rssReportCount: (count: "polled" | "new" | "queued" | "ignored") => `rss-report-${count}`,
  /** The first classified error on a sync's report line. */
  rssReportError: "rss-report-error",
  // Backup: the export and restore controls and what a read archive holds.
  backupDownload: "backup-download",
  backupChooseFile: "backup-choose-file",
  backupFileName: "backup-file-name",
  /** The restore availability line, while the check is still running. */
  backupStatusChecking: "backup-status-checking",
  /** The restore availability line once the check answered. */
  backupStatus: "backup-status",
  backupReadArchive: "backup-read-archive",
  backupRestore: "backup-restore",
  backupSourceEngine: "backup-source-engine",
  /** Every category destination path field a restore asks for. */
  backupRemap: "backup-remap",
  /** The file name on the status line once an export is saved. */
  backupSavedFile: "backup-saved-file",
  /** A failure on the Backup panel's status line. */
  backupError: "backup-error",
  /** A restore's note on the status line, by what it did (staged, restored). */
  backupRestoreOutcome: (outcome: "staged" | "restored") => `backup-restore-outcome-${outcome}`,
  /** The history count inside a restore's note. */
  backupRestoreHistoryJobs: "backup-restore-history-jobs",
  // Scripts: a post-processing job row's controls and the test dialog.
  ppJobEnabled: "pp-job-enabled",
  ppJobReapply: "pp-job-reapply",
  ppJobMoveUp: "pp-job-move-up",
  ppJobMoveDown: "pp-job-move-down",
  ppJobTest: "pp-job-test",
  ppJobDelete: "pp-job-delete",
  ppTestAgain: "pp-test-again",
  ppTestClose: "pp-test-close",
  ppTestArguments: "pp-test-arguments",
  ppTestLog: "pp-test-log",
  /** A secret's used-by cell, by whether anything uses it (used, unused). */
  secretUsage: (state: "used" | "unused") => `secret-usage-${state}`,
  // Script runs: the trigger filter, the status tabs and an opened run.
  scriptRunsTrigger: "script-runs-trigger",
  scriptRunsStatus: "script-runs-status",
  scriptRunOutput: "script-run-output",
  scriptRunCopy: "script-run-copy",
  scriptRunExitCode: "script-run-exit-code",

  // Webhooks: the list, a webhook's editor, its test and its deliveries.
  webhookEnabled: "webhook-enabled",
  webhookTest: "webhook-test",
  webhookDeliveries: "webhook-deliveries",
  webhookRemove: "webhook-remove",
  /** How a delivery or a test ended, by its outcome. */
  webhookOutcome: (outcome: string) => `webhook-outcome-${outcome}`,
  webhookEvent: (event: string) => `webhook-event-${event}`,
  /** A template field's parts, by the field (ADDRESS, BODY). */
  webhookTemplate: (field: string) => `webhook-template-${field}`,
  webhookTemplateFacts: (field: string) => `webhook-template-${field}-facts`,
  webhookTemplateFact: (field: string, name: string) => `webhook-template-${field}-fact-${name}`,
  webhookTemplatePreview: (field: string) => `webhook-template-${field}-preview`,
  webhookTemplateSample: (field: string) => `webhook-template-${field}-sample`,
  webhookTemplateText: (field: string) => `webhook-template-${field}-text`,
  /** What is wrong with a template, or with a header, said under it; `data-problem` carries the code. */
  webhookTemplateProblem: (field: string) => `webhook-template-${field}-problem`,
  webhookHeaderProblem: "webhook-header-problem",
  webhookHeaderAdd: "webhook-header-add",
  webhookHeaderName: (index: number) => `webhook-header-${index}-name`,
  webhookHeaderValue: (index: number) => `webhook-header-${index}-value`,
  webhookHeaderRemove: (index: number) => `webhook-header-${index}-remove`,
  searchSourceHeaderAdd: "search-source-header-add",
  searchSourceHeaderName: (index: number) =>
    `search-source-header-${index}-name`,
  searchSourceHeaderValue: (index: number) =>
    `search-source-header-${index}-value`,
  searchSourceHeaderRemove: (index: number) =>
    `search-source-header-${index}-remove`,
  webhookTestSend: "webhook-test-send",
  webhookDeliveriesOf: "webhook-deliveries-of",

  // Backup storage and the stored backups table.
  backupCreate: "backup-create",
  backupStorageSave: "backup-storage-save",
  storedBackupDownload: "stored-backup-download",
  storedBackupDelete: "stored-backup-delete",
  /** A stored backup's status cell, by its status (ready, creating, failed). */
  storedBackupStatus: (status: "ready" | "creating" | "failed") => `stored-backup-status-${status}`,
} as const;

/** The first-run setup's steps. */
export const firstRunIds = {
  /** The key a control shared with the scripts settings page takes here, for that page's own builders. */
  key: (id: string) => `first-run-${id}`,
  /** The step's documentation page. */
  readMore: "first-run-read-more",
  /** What the operator means to download with. */
  interest: (interest: "usenet" | "torrents") => `first-run-interest-${interest}`,
  interestsContinue: "first-run-interests-continue",
  /** The step that asks whether the steps behind it are walked now. */
  gateNow: (gate: "network" | "trackers") => `first-run-${gate}-now`,
  gateSkip: (gate: "network" | "trackers") => `first-run-${gate}-skip`,
  gateBack: (gate: "network" | "trackers") => `first-run-${gate}-back`,
  /** A saved proxy by its id, and a linked VPN account by its own. */
  connection: (id: number) => `first-run-connection-${id}`,
  connectionAccount: (id: number) => `first-run-connection-account-${id}`,
  connectionAccounts: "first-run-connection-accounts",
  connectionProxies: "first-run-connection-proxies",
  connectionAddProxy: "first-run-connection-add-proxy",
  connectionLinkAccount: "first-run-connection-link-account",
  connectionsBack: "first-run-connections-back",
  connectionsContinue: "first-run-connections-continue",
  connectionsRetry: "first-run-connections-retry",
  /** A kind of DNS setting, its button to add one, and a saved one by its id. */
  dnsSection: (section: "dnsLists" | "dnsNameProfiles" | "dnsProfiles") => `first-run-${section}`,
  dnsAdd: (section: "dnsLists" | "dnsNameProfiles" | "dnsProfiles") => `first-run-${section}-add`,
  dnsRow: (section: "dnsLists" | "dnsNameProfiles" | "dnsProfiles", id: string) => `first-run-${section}-${id}`,
  dnsIntro: "first-run-dns-intro",
  dnsConfigure: "first-run-dns-configure",
  dnsBack: "first-run-dns-back",
  dnsContinue: "first-run-dns-continue",
  dnsRetry: "first-run-dns-retry",
  /** The connection chosen for a consumer, by the product's key for it. */
  route: (consumer: string) => `first-run-route-${consumer}`,
  /** The DNS profile chosen for a consumer's route, and why the route cannot take it. */
  routeDns: (consumer: string) => `first-run-route-dns-${consumer}`,
  routeDnsProblem: (consumer: string) => `first-run-route-dns-problem-${consumer}`,
  routesBack: "first-run-routes-back",
  routesContinue: "first-run-routes-continue",
  /** The drawing of the routes just chosen. */
  overviewFlow: "first-run-overview-flow",
  overviewBack: "first-run-overview-back",
  overviewContinue: "first-run-overview-continue",
  overviewRetry: "first-run-overview-retry",
  /** The connection a new provider leaves on. */
  providerConnection: "first-run-provider-connection",
  /** A saved tracker rule, by its id. */
  tracker: (id: number) => `first-run-tracker-${id}`,
  trackerRoute: "first-run-tracker-route",
  trackerSave: "first-run-tracker-save",
  trackerCancel: "first-run-tracker-cancel",
  trackerAddAnother: "first-run-tracker-add-another",
  trackerBack: "first-run-tracker-back",
  trackerSkip: "first-run-tracker-skip",
  trackerContinue: "first-run-tracker-continue",
  torrentImportBack: "first-run-torrent-import-back",
  torrentImportSkip: "first-run-torrent-import-skip",
  torrentImportContinue: "first-run-torrent-import-continue",
  /** What one interest's config file brings: every import id below is inside its slot. */
  importSlot: (slot: "usenet" | "torrents") => `first-run-import-slot-${slot}`,
  /** The config file's drop target, and the file input behind it. */
  importFile: "first-run-import-file",
  importFileInput: "first-run-import-file-input",
  /** The same for qBittorrent's categories file. */
  importCategories: "first-run-import-categories",
  importCategoriesInput: "first-run-import-categories-input",
  /** A section found in the file, its checkbox and what applying it came to, by the product's section value. */
  importSection: (section: string) => `first-run-import-section-${section}`,
  importSelect: (section: string) => `first-run-import-select-${section}`,
  importOutcome: (section: string) => `first-run-import-outcome-${section}`,
  importApply: "first-run-import-apply",
  importBack: "first-run-import-back",
  importSkip: "first-run-import-skip",
  importContinue: "first-run-import-continue",
  /** A script the file names, by its file name. */
  importedScript: (fileName: string) => `first-run-imported-script-${fileName}`,
  scriptsRefresh: "first-run-scripts-refresh",
  scriptsAdd: "first-run-scripts-add",
  scriptsBack: "first-run-scripts-back",
  scriptsSkip: "first-run-scripts-skip",
  scriptsContinue: "first-run-scripts-continue",
} as const;

/** The import of qBittorrent's torrents. */
export const torrentImportIds = {
  /** The button that picks the folder, and the file input behind it. */
  picker: "torrent-import-picker",
  pickerInput: "torrent-import-picker-input",
  /** The same for qBittorrent's config, and why it was not taken. */
  config: "torrent-import-config",
  configInput: "torrent-import-config-input",
  configError: "torrent-import-config-error",
  /** A path mapping and its controls, by its place in the list. */
  mapRow: (index: number) => `torrent-import-map-${index}`,
  mapFrom: (index: number) => `torrent-import-map-from-${index}`,
  mapTo: (index: number) => `torrent-import-map-to-${index}`,
  mapRemove: (index: number) => `torrent-import-map-remove-${index}`,
  mapProblem: (index: number) => `torrent-import-map-problem-${index}`,
  mapAdd: "torrent-import-map-add",
  preview: "torrent-import-preview",
  import: "torrent-import-apply",
  stop: "torrent-import-stop",
  progress: "torrent-import-progress",
  /** A torrent's row and what is in it, by qBittorrent's id for the torrent in lower case. */
  row: (id: string) => testIds.row("torrent-import", id),
  select: (id: string) => `torrent-import-select-${id}`,
  pathState: (id: string) => `torrent-import-path-state-${id}`,
  outcome: (id: string) => `torrent-import-outcome-${id}`,
  selectPage: "torrent-import-select-page",
  selectAll: "torrent-import-select-all",
  selectNone: "torrent-import-select-none",
  total: (
    of:
      | "torrents"
      | "USABLE"
      | "MISSING"
      | "NOT_A_FOLDER"
      | "NOT_MAPPED"
      | "alreadyHere"
      | "selected"
      | "added"
      | "refused"
      | "failed",
  ) => `torrent-import-total-${of}`,
} as const;

/** The runtime screens: monitoring, logs and the NZB analyzer. */
export const runtimeIds = {
  monitoringPipeline: "monitoring-pipeline",
  monitoringConnections: "monitoring-connections",
  monitoringDepths: "monitoring-depths",
  monitoringProviders: "monitoring-providers",
  logsLevel: "logs-level",
  logsDirectives: "logs-directives",
  // The tail button carries the action it offers.
  logsPauseTail: "logs-pause-tail",
  logsResumeTail: "logs-resume-tail",
  /** The tail's state note (following, paused, disconnected). */
  logsTail: (state: "following" | "paused" | "disconnected") => `logs-tail-${state}`,
  analyzerDrop: "analyzer-drop",
  analyzerMagnet: "analyzer-magnet",
  analyzerAnalyze: "analyzer-analyze",
  analyzerReport: "analyzer-report",
  analyzerCopyReport: "analyzer-copy-report",
  analyzerDownloadJson: "analyzer-download-json",
} as const;
// testids:end
