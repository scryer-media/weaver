// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Setting keys read by more than one domain.

// The post-processing scripts directory.
pub const SCRIPT_DIRECTORY_KEY: &str = "post_processing.script_directory.v1";

// The folder backups are kept in, when it is not the data folder's own.
pub const BACKUP_STORAGE_KEY: &str = "backup.custom_path";

// The folder a new profile's download folders go in, kept until they are
// saved.
pub const PENDING_DOWNLOAD_ROOT_KEY: &str = "bootstrap.pending_download_root";

// The app's own folder, as it was when the saved paths were written.
pub const APP_ROOT_KEY: &str = "app_root";

// The folder the database, key and logs are kept in.
pub const DATA_DIR_KEY: &str = "data_dir";

// The folder downloads are worked on in.
pub const INTERMEDIATE_DIR_KEY: &str = "intermediate_dir";

// What `INTERMEDIATE_DIR_KEY` was called before.
pub const LEGACY_INTERMEDIATE_DIR_KEY: &str = "output_dir";

// The folder finished downloads are delivered to.
pub const COMPLETE_DIR_KEY: &str = "complete_dir";

// The folder watched for new NZB files.
pub const WATCH_FOLDER_PATH_KEY: &str = "watch_folder.path";

// The folder a torrent session's state is kept in.
pub const TORRENT_SESSION_DIR_KEY: &str = "torrent.session_dir";

// The folder torrents download in until they are complete.
pub const TORRENT_INCOMPLETE_DIR_KEY: &str = "torrent.incomplete_dir";
