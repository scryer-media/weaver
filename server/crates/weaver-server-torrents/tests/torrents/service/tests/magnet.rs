// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_auth::auth::CallerScope;
use weaver_torrent::Magnet;

const OWN: &str = "http://z.invalid/announce?passkey=own";
const SECOND: &str = "http://b.invalid/announce?passkey=second";
const THIRD: &str = "udp://a.invalid:80";
const SEED: &str = "http://seed.invalid/files";

// A torrent of two files, added paused, naming `OWN` in its metainfo.
async fn added(rig: &Rig, name: &str, seed: u8, private: bool) -> JobId {
    let files: [(&str, &[u8]); 2] = [
        (&format!("{name}/a.bin"), &[seed; 2000]),
        (&format!("{name}/b.bin"), &[seed; 1000]),
    ];
    let metainfo = metainfo(name, &files, 1024, private);
    rig.service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&metainfo, OWN)))
        })
        .await
        .unwrap()
}

async fn link(rig: &Rig, job_id: JobId, scope: CallerScope) -> Magnet {
    let links = rig.service.magnet_links(&[job_id], scope).await;
    Magnet::parse(&links[&job_id]).unwrap()
}

// A public torrent's link carries its trackers in tier order and its web
// seeds, and Weaver's own parser reads back the hashes, name, length,
// trackers and seeds it was written from. The trackers come from the list
// the torrent holds, the web seeds from its metainfo.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_public_torrents_link_carries_its_trackers_and_web_seeds() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = added(&rig, "public", 1, false).await;
    rig.service
        .add_trackers(
            job_id,
            vec![vec![SECOND.to_owned()], vec![THIRD.to_owned()]],
        )
        .await
        .unwrap();
    rig.service
        .add_web_seeds(job_id, vec![SEED.to_owned()])
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();

    let magnet = link(&rig, job_id, CallerScope::Admin).await;
    assert_eq!(
        magnet.as_id20().map(|id| id.as_string()),
        view.infohash_v1.clone()
    );
    assert_eq!(magnet.as_id32(), None);
    assert_eq!(magnet.name.as_deref(), Some("public"));
    assert_eq!(magnet.exact_length, Some(3000));
    assert_eq!(magnet.trackers, [OWN, SECOND, THIRD]);
    // A seed of a torrent of more than one file names a folder.
    assert_eq!(magnet.web_seeds, [format!("{SEED}/")]);
    rig.service.stop().await;
}

// A Control caller reads tracker URLs whole and no web seed; a Read caller
// and a script run read neither. A URL is left out, never written
// redacted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_holds_only_what_its_caller_may_read_whole() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = added(&rig, "scoped", 2, false).await;
    rig.service
        .add_web_seeds(job_id, vec![SEED.to_owned()])
        .await
        .unwrap();

    let control = link(&rig, job_id, CallerScope::Control).await;
    assert_eq!(control.trackers, [OWN]);
    assert!(control.web_seeds.is_empty());
    for scope in [CallerScope::Read, CallerScope::ScriptRun] {
        let links = rig.service.magnet_links(&[job_id], scope).await;
        let text = &links[&job_id];
        assert!(!text.contains("&tr="), "{text}");
        assert!(!text.contains("&ws="), "{text}");
        assert!(!text.contains("invalid"), "{text}");
        let read = Magnet::parse(text).unwrap();
        assert_eq!(read.name.as_deref(), Some("scoped"));
        assert_eq!(read.exact_length, Some(3000));
    }
    rig.service.stop().await;
}

// A private torrent's link names no tracker, even to an Admin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_private_torrents_link_names_no_tracker() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = added(&rig, "private", 3, true).await;
    let links = rig
        .service
        .magnet_links(&[job_id], CallerScope::Admin)
        .await;
    let text = &links[&job_id];
    assert!(!text.contains("&tr="), "{text}");
    assert!(!text.contains("passkey"), "{text}");
    let magnet = Magnet::parse(text).unwrap();
    assert!(magnet.trackers.is_empty());
    assert_eq!(magnet.exact_length, Some(3000));
    rig.service.stop().await;
}

// Before its metadata is known a torrent's privacy is not: its link names
// no tracker and no length. The batch answers each torrent it holds, in
// one load, and leaves out an id it does not hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_before_the_metadata_has_no_trackers_and_no_length() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let hash = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
    let fetching = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!(
                "magnet:?xt=urn:btih:{hash}&dn=early&tr=http%3A%2F%2Ft.invalid%2Fannounce"
            )))
        })
        .await
        .unwrap();
    let known = added(&rig, "known", 4, false).await;

    let loads = rig.service.magnet_loads();
    let links = rig
        .service
        .magnet_links(&[fetching, known, JobId(999_999)], CallerScope::Admin)
        .await;
    assert_eq!(rig.service.magnet_loads(), loads + 1);
    assert_eq!(links.len(), 2);
    assert_eq!(
        links[&fetching],
        format!("magnet:?xt=urn:btih:{hash}&dn=early")
    );
    let known = Magnet::parse(&links[&known]).unwrap();
    assert_eq!(known.exact_length, Some(3000));
    assert_eq!(known.trackers, [OWN]);
    rig.service.stop().await;
}

// A magnet link of exactly `bytes` bytes naming `hash`, padded with a key
// the link's reader passes over.
fn link_of_length(hash: &str, bytes: usize) -> String {
    let head = format!("magnet:?xt=urn:btih:{hash}&dn=long&x.pad=");
    format!("{head}{}", "a".repeat(bytes - head.len()))
}

// A link at the length bound is taken; one a byte longer is refused whole,
// as invalid input that names the bound, and leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_link_past_its_length_bound_is_refused() {
    use crate::torrents::service::intake::MAX_MAGNET_LINK_BYTES;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let at = link_of_length(
        "abababababababababababababababababababab",
        MAX_MAGNET_LINK_BYTES,
    );
    assert_eq!(at.len(), MAX_MAGNET_LINK_BYTES);
    let taken = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(at))
        })
        .await
        .unwrap();
    let over = link_of_length(
        "bcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbc",
        MAX_MAGNET_LINK_BYTES + 1,
    );
    let Err(AddError::Invalid(message)) = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(over))
        })
        .await
    else {
        panic!("a link past the bound was not refused as invalid");
    };
    assert!(
        message
            .to_string()
            .contains(&MAX_MAGNET_LINK_BYTES.to_string())
    );
    let held: Vec<JobId> = rig
        .db
        .list_torrents()
        .unwrap()
        .into_iter()
        .map(|record| record.job_id)
        .collect();
    assert_eq!(held, [taken]);
    rig.service.stop().await;
}

// A link naming more trackers than the bound is added, never refused: it
// keeps the first of them, in the link's order, in its stored list and the
// list it is shown by.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_keeps_the_first_trackers_up_to_its_bound() {
    use crate::torrents::service::intake::MAX_MAGNET_TRACKERS;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let url = |n: usize| format!("http://t{n}.invalid/announce");
    let mut link = "magnet:?xt=urn:btih:dededededededededededededededededededede".to_owned();
    for n in 0..MAX_MAGNET_TRACKERS + 5 {
        link.push_str(&format!("&tr=http%3A%2F%2Ft{n}.invalid%2Fannounce"));
    }
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(link))
        })
        .await
        .unwrap();
    let kept: Vec<String> = (0..MAX_MAGNET_TRACKERS).map(url).collect();
    let mut stored = rig.db.list_torrent_trackers(job_id).unwrap();
    stored.sort_by_key(|tracker| tracker.tier);
    assert_eq!(
        stored
            .into_iter()
            .map(|tracker| tracker.url)
            .collect::<Vec<_>>(),
        kept
    );
    let mut shown = rig.service.trackers(job_id).await.unwrap();
    shown.sort_by_key(|tracker| tracker.tier);
    assert_eq!(
        shown
            .into_iter()
            .map(|tracker| tracker.url)
            .collect::<Vec<_>>(),
        kept
    );
    // Its fetch is handed those it kept, one to a tier, not the link's own.
    let handed: Vec<_> =
        crate::torrents::service::locked(&rig.service.inner.holds.seams.resolve_tiers)
            .iter()
            .filter(|(job, _)| *job == job_id)
            .map(|(_, tiers)| tiers.clone())
            .collect();
    let tiers: Vec<Vec<String>> = kept.iter().map(|url| vec![url.clone()]).collect();
    assert_eq!(handed, [Some(tiers)]);
    rig.service.stop().await;
}
