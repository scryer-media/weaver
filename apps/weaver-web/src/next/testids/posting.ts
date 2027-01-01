// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The `data-testid`s of the Upload screen: its tabs, the new-job form and
 * its preview, the list of upload jobs, and an upload job's own screen.
 *
 * An ID names the part an element plays, never what it says: a wording change
 * must not move one. Keyed builders take the product's own key (a job id, a
 * status, a hold or error code, a server id), never its caption. The form's
 * fields are the settings framework's `field-<id>`: `field-posting-name`,
 * `field-posting-base`, `field-posting-profile`, the first run's
 * `field-posting-first-groups` and `field-posting-first-from`, and each
 * setting's `field-posting-<setting>`.
 *
 * The end-to-end suite keeps a copy of everything between the markers in its
 * own package, and a check that the two stay equal.
 */

// testids:begin
/** The Upload screen and an upload job's screen. */
export const postingIds = {
  // The list's status filter.
  statusFilter: "upload-status-filter",
  // The title bar's Upload menu, its entry for each kind of new job, and the
  // saved defaults and profiles; and the way back to the jobs from either.
  addOpen: "upload-add-open",
  addMenu: "upload-add-menu",
  addKind: (kind: "usenet" | "torrent") => `upload-add-${kind}`,
  defaultsOpen: "upload-defaults-open",
  back: "upload-back",
  // Turning Usenet uploads on (the rights notice, and the note to a key that
  // may not) and off (its button and confirmation).
  optInDialog: "dialog-upload-opt-in",
  optInAdminDialog: "dialog-upload-opt-in-admin",
  optOut: "upload-opt-out",
  optOutDialog: "dialog-upload-opt-out",
  // The empty list's button for each kind of new job.
  emptyAdd: (kind: "usenet" | "torrent") => `upload-empty-add-${kind}`,

  // The new-job form: the inputs held, each by its path, with its remove;
  // the buttons that add a file or a folder; the servers chosen, each by its
  // id, and the menu that adds one; the first run's save; and the form's
  // own actions.
  input: (path: string) => `upload-input-${path}`,
  inputRemove: "upload-input-remove",
  addFile: "upload-add-file",
  addFolder: "upload-add-folder",
  server: (serverId: string | number) => `upload-server-${serverId}`,
  serverRemove: "upload-server-remove",
  serverEnable: (serverId: string | number) =>
    `upload-server-enable-${serverId}`,
  serverAdd: "upload-server-add",
  saveDefaults: "upload-save-defaults",
  saveProfile: "upload-save-profile",
  preview: "upload-preview",
  start: "upload-start",

  // The preview: a figure by its key (files, archive, folders, empty,
  // articles, payload, recovery, staging), the renamed files and the files
  // left out, each listed file, and a rename's reason by the product's value.
  planField: (key: string) => `upload-plan-${key}`,
  renamed: "upload-renamed",
  renamedFile: "upload-renamed-file",
  renamedReason: (reason: string) => `upload-renamed-reason-${reason}`,
  leftOut: "upload-left-out",
  leftOutFile: "upload-left-out-file",

  // A list row, keyed by the job's id, and its parts: the status by the
  // product's value and the posted articles. The parts are not under the
  // row's `upload-row-` prefix, which finds rows.
  row: (jobId: string | number) => `upload-row-${jobId}`,
  rowPrefix: "upload-row-",
  rowStatus: (status: string) => `upload-entry-status-${status}`,
  rowPercent: "upload-entry-percent",
  rowEta: "upload-entry-eta",
  statusTabs: "upload-status",
  loadMore: "upload-load-more",

  // An upload job's screen: its status and hold by the product's value, a
  // progress figure by its key (status, posted, hashed, sent, checked, bytes, size,
  // failed-tries, reposts, elapsed, profile, base-dir, tags), the error code
  // and reason by the product's value and the error text, and the last try's
  // rows by their key (server, message-id, reply, sends, message-ids), its
  // stage by the product's value.
  jobStatus: (status: string) => `upload-job-status-${status}`,
  jobHold: (code: string) => `upload-job-hold-${code}`,
  field: (key: string) => `upload-field-${key}`,
  errorCode: (code: string) => `upload-error-code-${code}`,
  errorReason: (reason: string) => `upload-error-reason-${reason}`,
  errorText: "upload-error-text",
  lastTry: (key: string) => `upload-last-try-${key}`,
  lastTryStage: (stage: string) => `upload-last-try-stage-${stage}`,

  // The job's inspector beside the list, and its close button.
  inspector: "upload-inspector",
  inspectorClose: "upload-inspector-close",
  // The job's actions, and its two confirmations' dialog ids.
  jobPause: "upload-job-pause",
  jobResume: "upload-job-resume",
  jobCancel: "upload-job-cancel",
  jobNzb: "upload-job-nzb",
  // A 7z job's archive password: on the new job's form, and in a job's
  // inspector. The form's toggles are fields named `posting-encrypt`,
  // `posting-generate-password` and `posting-password-in-nzb`.
  password: "upload-password",
  passwordShow: "upload-password-show",
  passwordCopy: "upload-password-copy",
  jobPassword: "upload-job-password",
  jobPasswordPlace: "upload-job-password-place",
  jobRemove: "upload-job-remove",
  cancelDialog: "upload-cancel",
  removeDialog: "upload-remove",
} as const;
// testids:end
