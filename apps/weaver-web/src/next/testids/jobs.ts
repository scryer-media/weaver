// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The `data-testid`s of the jobs, scripts and scheduling pages.
 *
 * An ID names the part an element plays, never what it says: a wording change
 * must not move one. Keyed builders take the product's own key (a queue event,
 * a run status), never its caption.
 *
 * The end-to-end suite keeps a copy of everything between the markers in its
 * own package, and a check that the two stay equal.
 */

// testids:begin
/** The jobs, scripts and scheduling pages. */
export const jobIds = {
  // The scripts settings page.
  scriptDirectory: "script-directory",
  // A toolchain the daemon installs for scripts, keyed by the runtime, and an upgrade by its version too.
  scriptRuntime: (runtime: string) => `script-runtime-${runtime}`,
  scriptRuntimeVersion: (runtime: string) => `script-runtime-version-${runtime}`,
  scriptRuntimeDownload: (runtime: string) => `script-runtime-download-${runtime}`,
  scriptRuntimeUpgrade: (runtime: string, version: string) => `script-runtime-upgrade-${runtime}-${version}`,
  scriptRuntimeRemove: (runtime: string) => `script-runtime-remove-${runtime}`,
  scriptRuntimeAutoUpdate: (runtime: string) => `script-runtime-auto-update-${runtime}`,

  // A job's script runs, keyed by the event that started them and how each ended.
  scriptEventGroup: (event: string) => `script-event-${event}`,
  scriptRun: "script-run",
  scriptRunUnconfined: "script-run-unconfined",
  scriptRunStatus: (status: string) => `script-run-status-${status}`,

  // A job's tags: its chips, the editor that adds and takes them off, and
  // the rail filter, keyed by the tag ("" is jobs with none).
  jobTags: "job-tags",
  tagEditor: "tag-editor",
  tagInput: "tag-input",
  tagFilter: (tag: string) => `tag-filter-${tag}`,

  // Archiving a history entry: the action, and the mark on an archived entry.
  historyArchive: "history-archive",
  historyArchived: (jobId: string | number) => `history-archived-${jobId}`,
  // A history row's own actions, keyed by the job's id. Not under the row's
  // `history-row-` prefix, which finds rows.
  historyRowArchive: (jobId: string | number) => `history-entry-archive-${jobId}`,
  historyRowDelete: (jobId: string | number) => `history-entry-delete-${jobId}`,
  jobArchive: "job-archive",
  // The whole job's percentage on its own screen, one per bar, keyed by the
  // bar's phase ("job" for the lone bar of a job in no phase).
  jobProgress: (bar: string) => `job-progress-${bar}`,
  jobProgressPrefix: "job-progress-",
  jobArchived: "job-archived",

  // A job page's lists past one page: the control that loads the next, and a file kept only as a record.
  jobFilesShowMore: "job-files-show-more",
  jobFileArchived: "job-file-archived",
  jobEventsShowMore: "job-events-show-more",

  // A job page's download panel: the panel, its archive lines keyed by node id, and a password's source group.
  jobDownload: "job-download",
  jobDownloadNode: (nodeId: string | number) => `job-download-node-${nodeId}`,
  jobDownloadPasswordOrigin: (group: string) => `job-download-password-${group}`,
  jobDownloadRecovery: "job-download-recovery",
  jobDownloadPending: "job-download-pending",
  jobDownloadUnrecorded: "job-download-unrecorded",

  // A row's menu: the menu, its entries keyed by what each does, and a choice's options.
  contextMenu: "context-menu",
  contextMenuItem: (id: string) => `context-menu-item-${id}`,
  contextMenuOption: (id: string, value: string) => `context-menu-option-${id}-${value}`,
} as const;
// testids:end
