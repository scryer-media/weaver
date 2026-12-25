// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#[cfg(test)]
use weaver_model::files::FileRole;

pub use weaver_server_jobs::jobs::model::*;

pub use weaver_server_torrent_store::torrents::live::ProtocolLiveAmong;

/// Which of some job ids a class still keeps live, for the composed
/// database. Blocking: called off the async runtime.
pub type LiveAmong = weaver_server_torrent_store::torrents::live::LiveAmong<crate::Database>;

/// Which jobs a class keeps live past their history row, for the composed
/// database; `None` when a history row is the whole job.
pub const fn live_of(protocol: Protocol) -> Option<LiveAmong> {
    weaver_server_torrent_store::torrents::live::live_of::<crate::Database>(protocol)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_status_word_no_writer_uses_shows_as_failed_and_never_as_ended() {
        let known = StoredStatus::read("downloading".to_owned());
        assert_eq!(known, StoredStatus::Known(ActiveStatus::Downloading));
        assert_eq!(known.job_status(None), JobStatus::Downloading);

        let unknown = StoredStatus::read("lantern".to_owned());
        assert_eq!(unknown, StoredStatus::Unknown("lantern".to_owned()));
        assert_eq!(unknown.ended(), None);
        let JobStatus::Failed { error } = unknown.job_status(None) else {
            panic!("an unknown word shows as failed");
        };
        assert_eq!(error.to_string(), "unknown status: lantern");
    }

    // A row with an unknown word is written over by whatever comes next, a
    // cleared state among it.
    #[test]
    fn a_stored_state_word_no_writer_uses_holds_no_value() {
        let read = |word| StoredState::read(word, RunState::parse);
        let paused = Some(RunState::Paused);
        assert_eq!(read(Some("paused")).known(), paused);
        assert!(read(Some("paused")).holds(paused));
        assert!(!read(Some("paused")).holds(None));
        assert!(read(None).holds(None));
        assert!(!read(None).holds(paused));
        let unknown = read(Some("lantern"));
        assert_eq!(unknown, StoredState::Unknown);
        assert_eq!(unknown.known(), None);
        assert!(!unknown.holds(None));
        assert!(!unknown.holds(paused));
    }

    fn file_with_ordinals(ordinals: &[u32]) -> FileSpec {
        FileSpec {
            filename: "file.bin".to_string(),
            role: FileRole::from_filename("file.bin"),
            groups: Vec::new(),
            posted_at_epoch: None,
            segments: ordinals
                .iter()
                .map(|&ordinal| SegmentSpec {
                    ordinal,
                    article_number: ordinal + 1,
                    bytes: ordinal * 10,
                    message_ids: MessageIds::new(vec![format!("id-{ordinal}")]),
                })
                .collect(),
        }
    }

    #[test]
    fn segment_lookup_finds_the_segment_of_each_ordinal() {
        let layouts: [&[u32]; 6] = [
            &[0, 1, 2, 3, 4, 5],
            &[0, 2, 3, 7, 9],
            &[1, 2, 3],
            &[5, 3, 0, 4, 1],
            &[],
            &[4],
        ];
        for ordinals in layouts {
            let mut file = file_with_ordinals(ordinals);
            for ordinal in 0..12 {
                // Each segment's bytes are ten times its ordinal.
                let expected = ordinals.contains(&ordinal).then_some(ordinal * 10);
                assert_eq!(
                    file.segment(ordinal).map(|segment| segment.bytes),
                    expected,
                    "ordinals {ordinals:?}, lookup {ordinal}"
                );
                assert_eq!(
                    file.segment_mut(ordinal).map(|segment| segment.bytes),
                    expected,
                    "ordinals {ordinals:?}, mutable lookup {ordinal}"
                );
            }
        }
    }

    #[test]
    fn persisted_status_parser_supports_moving() {
        assert_eq!(
            StoredStatus::read("moving".into()).job_status(None),
            JobStatus::Moving
        );
    }

    #[test]
    fn partial_round_trips_through_its_persisted_string_and_ends_like_complete() {
        assert_eq!(JobStatus::Partial.persisted_status(), "partial");
        assert_eq!(
            StoredStatus::read("partial".into()).job_status(None),
            JobStatus::Partial
        );
        assert_eq!(
            runtime_lanes_from_status_snapshot(&JobStatus::Partial),
            runtime_lanes_from_status_snapshot(&JobStatus::Complete)
        );
        assert_eq!(
            JobStatus::Partial.shortfall_stage(),
            Some(crate::post_processing::model::PipelineFailureStage::Extract)
        );
        assert_eq!(JobStatus::Complete.shortfall_stage(), None);
    }

    #[test]
    fn legacy_status_derivation_keeps_waiting_jobs_as_downloading() {
        assert_eq!(
            derive_legacy_job_status(
                DownloadState::Downloading,
                PostState::WaitingForVolumes,
                RunState::Active,
                None,
            ),
            JobStatus::Downloading
        );
    }

    #[test]
    fn runtime_lane_snapshot_maps_repairing_and_moving() {
        assert_eq!(
            runtime_lanes_from_status_snapshot(&JobStatus::Repairing),
            (
                DownloadState::Complete,
                PostState::Repairing,
                RunState::Active,
            )
        );
        assert_eq!(
            runtime_lanes_from_status_snapshot(&JobStatus::Moving),
            (
                DownloadState::Complete,
                PostState::Finalizing,
                RunState::Active,
            )
        );
    }
}
