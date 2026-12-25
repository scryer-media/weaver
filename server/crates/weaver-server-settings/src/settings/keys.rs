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
