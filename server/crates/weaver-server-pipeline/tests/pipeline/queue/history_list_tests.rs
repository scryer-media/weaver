// SPDX-License-Identifier: GPL-3.0-or-later

use weaver_server_pipeline::jobs::handle::JobInfo;
use weaver_server_pipeline::jobs::{FINISHED_JOBS_RUNTIME_CAP, JobId};
use weaver_server_pipeline::pipeline::queue::HistoryList;
use weaver_server_pipeline::pipeline::tests::finished_job_info;

// `count` finished jobs, newest first, each named by its place.
fn seeded(count: usize) -> Vec<JobInfo> {
    (0..count)
        .map(|place| {
            let mut job = finished_job_info(JobId(100_000 - place as u64));
            job.name = format!("job-{place}");
            job
        })
        .collect()
}

fn rows(list: &HistoryList) -> Vec<JobInfo> {
    list.iter().cloned().collect()
}

// Every id's place in the map is its first place in the list, and an id
// not in the list has none.
fn agrees(list: &HistoryList) {
    for (place, job) in list.iter().enumerate() {
        let first = list
            .iter()
            .position(|other| other.job_id == job.job_id)
            .unwrap();
        assert_eq!(list.place(job.job_id), Some(first), "row {place}");
        assert!(list.contains(job.job_id));
        assert!(list.get(job.job_id) == list.iter().nth(first));
    }
    assert_eq!(list.place(JobId(u64::MAX)), None);
    assert!(list.get(JobId(u64::MAX)).is_none());
}

// An edit changes that one row in place; an id not in the list is no edit.
#[test]
fn a_history_edit_changes_one_row_in_place() {
    let seed = seeded(FINISHED_JOBS_RUNTIME_CAP);
    let list = HistoryList::of(seed.clone());
    agrees(&list);
    let id = seed[417].job_id;
    let edited = list
        .edited(id, |job| job.name = "renamed".to_string())
        .unwrap();
    let mut expected = seed.clone();
    expected[417].name = "renamed".to_string();
    assert!(rows(&edited) == expected);
    agrees(&edited);
    // The list it was made from is as it was.
    assert!(rows(&list) == seed);
    assert!(list.edited(JobId(1), |job| job.name.clear()).is_none());
}

// A finished job goes first; past the cap the oldest leaves, and a job
// already listed moves to the front rather than showing twice.
#[test]
fn a_finished_job_goes_first_within_the_cap() {
    let seed = seeded(FINISHED_JOBS_RUNTIME_CAP);
    let list = HistoryList::of(seed.clone());
    let newest = finished_job_info(JobId(200_000));
    let added = list.with_newest(newest.clone(), FINISHED_JOBS_RUNTIME_CAP);
    let mut expected = vec![newest];
    expected.extend(seed[..FINISHED_JOBS_RUNTIME_CAP - 1].iter().cloned());
    assert!(rows(&added) == expected);
    agrees(&added);

    let mut again = seed[600].clone();
    again.name = "again".to_string();
    let moved = list.with_newest(again.clone(), FINISHED_JOBS_RUNTIME_CAP);
    let mut expected = vec![again];
    expected.extend(seed[..600].iter().cloned());
    expected.extend(seed[601..].iter().cloned());
    assert!(rows(&moved) == expected);
    agrees(&moved);

    let short = HistoryList::of(seed[..3].to_vec()).with_newest(seed[5].clone(), 2);
    assert!(rows(&short) == vec![seed[5].clone(), seed[0].clone()]);
    agrees(&short);
}

// Removal takes out every row of each named id, the rest kept in order.
#[test]
fn a_history_removal_keeps_the_rest_in_order() {
    let mut seed = seeded(FINISHED_JOBS_RUNTIME_CAP);
    // An id listed twice: the map names its first place, and removal takes
    // out both.
    seed[900] = seed[10].clone();
    let list = HistoryList::of(seed.clone());
    agrees(&list);
    assert_eq!(list.place(seed[10].job_id), Some(10));
    let gone = [seed[10].job_id, seed[0].job_id, seed[999].job_id];
    let removed = list.without(|id| gone.contains(&id));
    let expected = seed
        .iter()
        .enumerate()
        .filter(|(place, _)| ![0, 10, 900, 999].contains(place))
        .map(|(_, job)| job.clone())
        .collect::<Vec<_>>();
    assert!(rows(&removed) == expected);
    agrees(&removed);
    let empty = list.without(|_| true);
    assert!(empty.is_empty());
    agrees(&empty);
}
