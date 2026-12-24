// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a write queued on the database writer is for, as its timings and its
// failures name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WriteLabel {
    Archive,
    ArchiveJob,
    ArchiveTorrent,
    ArchiveTorrents,
    ArchiveJobs,
    InsertJobEvents,
    JobEvents,
    SaveGraphCheckpoint,
    Flush,
    RetryKeptArchives,
    JobWritesCommitted,
    ActiveServerAttribution,
    ActiveSupportFacts,
    ActiveDownloadSummary,
    SaveFileIdentities,
    SetActiveJobRuntime,
    SetActiveJobStagingDir,
    MoveActiveJobOutputDir,
    RecordJobPostProcessingFacts,
    SaveActiveJobRootPhase,
    SaveShareSend,
    SetNzbAdmitted,
    SetNzbPauseRelease,
    UpdateActiveJob,
    UpdateActiveJobQueuePositions,
    JobArticlesRead,
    NextUpRead,
    BandwidthUsageFlush,
    BandwidthUsagePrune,
    TorrentResume,
    TorrentCheckpoint,
    TorrentCheckpoints,
    TorrentCheckpointLetGo,
    TorrentMetainfo,
    TorrentSeedModes,
    FinishTorrentUnpack,
    TorrentUnpackOver,
    // A write named by its caller: the setting it keeps, or a test's.
    Named(&'static str),
}

impl WriteLabel {
    // Every label but a caller's own.
    const OWN: &'static [Self] = &[
        Self::Archive,
        Self::ArchiveJob,
        Self::ArchiveTorrent,
        Self::ArchiveTorrents,
        Self::ArchiveJobs,
        Self::InsertJobEvents,
        Self::JobEvents,
        Self::SaveGraphCheckpoint,
        Self::Flush,
        Self::RetryKeptArchives,
        Self::JobWritesCommitted,
        Self::ActiveServerAttribution,
        Self::ActiveSupportFacts,
        Self::ActiveDownloadSummary,
        Self::SaveFileIdentities,
        Self::SetActiveJobRuntime,
        Self::SetActiveJobStagingDir,
        Self::MoveActiveJobOutputDir,
        Self::RecordJobPostProcessingFacts,
        Self::SaveActiveJobRootPhase,
        Self::SaveShareSend,
        Self::SetNzbAdmitted,
        Self::SetNzbPauseRelease,
        Self::UpdateActiveJob,
        Self::UpdateActiveJobQueuePositions,
        Self::JobArticlesRead,
        Self::NextUpRead,
        Self::BandwidthUsageFlush,
        Self::BandwidthUsagePrune,
        Self::TorrentResume,
        Self::TorrentCheckpoint,
        Self::TorrentCheckpoints,
        Self::TorrentCheckpointLetGo,
        Self::TorrentMetainfo,
        Self::TorrentSeedModes,
        Self::FinishTorrentUnpack,
        Self::TorrentUnpackOver,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Archive => "archive",
            Self::ArchiveJob => "archive_job",
            Self::ArchiveTorrent => "archive_torrent",
            Self::ArchiveTorrents => "archive_torrents",
            Self::ArchiveJobs => "archive_jobs",
            Self::JobEvents => "job_events",
            Self::InsertJobEvents => "insert_job_events",
            Self::SaveGraphCheckpoint => "save_graph_checkpoint",
            Self::Flush => "flush",
            Self::RetryKeptArchives => "retry_kept_archives",
            Self::JobWritesCommitted => "job_writes_committed",
            Self::ActiveServerAttribution => "active_server_attribution",
            Self::ActiveSupportFacts => "active_support_facts",
            Self::ActiveDownloadSummary => "active_download_summary",
            Self::SaveFileIdentities => "save_file_identities",
            Self::SetActiveJobRuntime => "set_active_job_runtime",
            Self::SetActiveJobStagingDir => "set_active_job_staging_dir",
            Self::MoveActiveJobOutputDir => "move_active_job_output_dir",
            Self::RecordJobPostProcessingFacts => "record_job_post_processing_facts",
            Self::SaveActiveJobRootPhase => "save_active_job_root_phase",
            Self::SaveShareSend => "save_share_send",
            Self::SetNzbAdmitted => "set_nzb_admitted",
            Self::SetNzbPauseRelease => "set_nzb_pause_release",
            Self::UpdateActiveJob => "update_active_job",
            Self::UpdateActiveJobQueuePositions => "update_active_job_queue_positions",
            Self::JobArticlesRead => "job_articles_read",
            Self::NextUpRead => "next_up_read",
            Self::BandwidthUsageFlush => "bandwidth_usage_flush",
            Self::BandwidthUsagePrune => "bandwidth_usage_prune",
            Self::TorrentResume => "torrent_resume",
            Self::TorrentCheckpoint => "torrent_checkpoint",
            Self::TorrentCheckpoints => "torrent_checkpoints",
            Self::TorrentCheckpointLetGo => "torrent_checkpoint_let_go",
            Self::TorrentMetainfo => "torrent_metainfo",
            Self::TorrentSeedModes => "torrent_seed_modes",
            Self::FinishTorrentUnpack => "finish_torrent_unpack",
            Self::TorrentUnpackOver => "torrent_unpack_over",
            Self::Named(name) => name,
        }
    }
}

impl From<&'static str> for WriteLabel {
    fn from(name: &'static str) -> Self {
        Self::OWN
            .iter()
            .copied()
            .find(|label| label.as_str() == name)
            .unwrap_or(Self::Named(name))
    }
}

impl std::fmt::Display for WriteLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_label_is_read_back_from_its_own_name() {
        for label in WriteLabel::OWN {
            assert_eq!(WriteLabel::from(label.as_str()), *label);
        }
        assert_eq!(WriteLabel::from("gate"), WriteLabel::Named("gate"));
    }
}
