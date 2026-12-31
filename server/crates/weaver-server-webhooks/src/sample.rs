// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An event of each kind with everything it can say, for a preview and a test.

use weaver_server_db::persistence::StateError;
use weaver_server_history::history::cross_seed_sources::{CrossSeedOrigin, CrossSeedSourceKind};
use weaver_server_jobs::jobs::model::{HistoryStatus, Protocol};
use weaver_server_net::bandwidth::QuotaState;
use weaver_server_net::proxies::route_health::RouteKind;
use weaver_server_postproc::post_processing::facts::{
    CrossSeedAddedFacts, CrossSeedFailedFacts, CrossSeedFault, CrossSeedStarted, DeletionReason,
    DeliveredFiles, EventFacts, JobDeletedFacts, JobFacts, JobFinishedFacts, JobMarkedFacts,
    QuotaDirection, QuotaFacts, RouteDownFacts, RouteUpFacts, SeedingFinishedFacts,
    SeedingStoppedFacts, StoppedSeeding, ToldFacts, TorrentFacts, UrlFacts, UrlStatus,
};
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_settings::settings::model::SeedingAction;

const NAME: &str = "linux-image-26.04-amd64";

fn job(protocol: Protocol) -> JobFacts {
    JobFacts {
        job_id: 1,
        name: NAME.into(),
        category: Some("images".into()),
        protocol,
        size: 5_368_709_120,
        downloaded: 5_368_709_120,
        tags: vec!["linux".into(), "weekly".into()],
    }
}

pub(crate) fn facts(event: QueueEvent) -> Result<ToldFacts, StateError> {
    let nzb = || EventFacts::of_job(job(Protocol::Nzb), None);
    let torrent = || {
        EventFacts::of_job(
            job(Protocol::Torrent),
            Some(TorrentFacts {
                info_hash: "0123456789abcdef0123456789abcdef01234567".into(),
                tracker: Some("https://tracker.example.org:443".into()),
                ratio: 1.25,
            }),
        )
    };
    let deleted = JobDeletedFacts {
        reason: DeletionReason::Manual,
    };
    let quota = |state| {
        EventFacts::jobless().quota(QuotaFacts {
            egress_id: 1,
            direction: QuotaDirection::Download,
            state,
        })
    };
    let (route_kind, route_name) = (RouteKind::WireGuard, String::from("Home VPN"));
    let facts = match event {
        QueueEvent::NzbAdded | QueueEvent::NzbNamed | QueueEvent::NzbDownloaded => nzb(),
        QueueEvent::FileDownloaded
        | QueueEvent::TorrentAdded
        | QueueEvent::TorrentDownloaded
        | QueueEvent::JobAdded
        | QueueEvent::JobDownloaded => torrent(),
        QueueEvent::NzbDeleted => nzb().deleted(deleted),
        QueueEvent::TorrentDeleted | QueueEvent::JobDeleted => torrent().deleted(deleted),
        QueueEvent::NzbMarked | QueueEvent::TorrentMarked => nzb().marked(JobMarkedFacts {
            mark: weaver_server_history::history::nzbget_state::NzbgetMarkStatus::Good,
        }),
        QueueEvent::JobFinished => torrent().finished(
            JobFinishedFacts {
                status: HistoryStatus::Complete,
                stage: None,
                message: None,
                duration: 312,
                output_folder: Some(format!("/downloads/complete/{NAME}")),
                file_count: None,
            },
            Some(DeliveredFiles::of([
                format!("{NAME}.iso"),
                format!("{NAME}.iso.sha256"),
            ])),
        ),
        QueueEvent::UrlCompleted => EventFacts::jobless().url(UrlFacts {
            url: Some("https://example.org:443".into()),
            status: UrlStatus::Success,
            category: Some("images".into()),
        }),
        QueueEvent::SeedingFinished => torrent().seeding_finished(SeedingFinishedFacts {
            action: SeedingAction::Stop,
        }),
        QueueEvent::SeedingStopped => torrent().seeding_stopped(SeedingStoppedFacts {
            reason: StoppedSeeding::Paused,
        }),
        QueueEvent::QuotaNormal => quota(QuotaState::Normal),
        QueueEvent::QuotaTrickle => quota(QuotaState::Trickle),
        QueueEvent::QuotaStopped => quota(QuotaState::Stopped),
        QueueEvent::RouteDown => EventFacts::jobless().route_down(RouteDownFacts {
            egress_id: 1,
            route_kind,
            route_name,
            reason: "the handshake timed out".into(),
        }),
        QueueEvent::RouteUp => EventFacts::jobless().route_up(RouteUpFacts {
            egress_id: 1,
            route_kind,
            route_name,
        }),
        QueueEvent::CrossSeedAdded => torrent().cross_seed_added(CrossSeedAddedFacts {
            source_job_id: 41,
            source_kind: CrossSeedSourceKind::Usenet,
            origin: CrossSeedOrigin::Search,
            outcome: CrossSeedStarted::Added,
        }),
        QueueEvent::CrossSeedFailed => {
            EventFacts::jobless().cross_seed_failed(CrossSeedFailedFacts {
                info_hash: Some("0123456789abcdef0123456789abcdef01234567".into()),
                source_job_id: Some(41),
                source_kind: Some(CrossSeedSourceKind::Torrent),
                origin: CrossSeedOrigin::Feed,
                outcome: CrossSeedFault::NotProven,
            })
        }
    };
    facts
        .told()
        .map_err(|error| StateError::Database(error.into()))
}
