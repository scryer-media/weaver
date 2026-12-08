# Weaver 0.17.9 release notes

Everything below is new since 0.17.8.

## Highlights

- **Bulk cancel keeps torrent files.** Cancelling several downloads no
  longer deletes the files of the torrents among them unless you ask.
- **The detail panel closes.** It has a close button, and Escape or a
  second click on the row closes it too.
- **Removing a usenet download asks first** from the detail panel.
- **A password in an NZB's file name** no longer shows up in the job's
  name or folder.

## Fixes

- **Bulk cancel and torrents.** When the selection may include a
  torrent, the cancel dialog offers "Also delete the files of torrents",
  unticked. Left unticked, each torrent is cancelled and its files stay
  on disk, as with a single remove.
- **Detail panel.**
  - A close button sits at the top of the panel.
  - Escape closes it, unless a dialog is open over it or you are typing
    in a field. With a dialog open, Escape closes only the dialog.
  - Clicking the open row again closes the panel.
- **Remove download** in the detail panel asks for confirmation before
  cancelling a usenet job, as the row's cancel button does. Torrents
  keep their own remove dialog.
- **Passwords in file names.** An NZB named `Name{{password}}.nzb`, from
  a watched folder or an upload, still uses the password, but the job
  is named, and its folder made, from `Name` alone.
- **Torrent renames and case.** Renaming a torrent's file to a name that
  differs from another file or folder only in case is refused with
  `NAME_TAKEN`, so two files cannot become one path on a volume that
  ignores case. A file can still be renamed to its own name in another
  case.

## API changes

- **New argument:** `cancelQueueItems` takes `deleteTorrentFiles`,
  default `true`. With `false`, the torrents among the cancelled jobs
  keep their files. Existing callers are unchanged.
