// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Seeded operations on one queue. Each step holds the maintained counts to
// a walk of the queue, and every item handed out to the order the queue
// documents: class, then priority, then rank (unranked last), then the
// sequence the item was put in under, worked out here from the steps taken.
// An item a server refused since it was taken goes back to its place.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use weaver_server_base::jobs::ids::{JobId, NzbFileId, SegmentId};

use super::super::*;

// A small deterministic generator, so a failing seed replays exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

const JOB: JobId = JobId(7);

fn segment(file_index: u32, segment_number: u32) -> SegmentId {
    SegmentId {
        file_id: NzbFileId {
            job_id: JOB,
            file_index,
        },
        segment_number,
    }
}

// What the test expects of one queued item: the fields it was put in with
// and the place they give it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Expected {
    class: u8,
    priority: u32,
    rank: Option<u32>,
    sequence: u64,
    byte_estimate: u32,
    retry_count: u32,
    is_recovery: bool,
    exclude_servers: weaver_nntp::ServerSet,
    avoid_server: Option<usize>,
}

impl Expected {
    fn place(&self) -> (u8, u32, u32, u64) {
        (
            self.class,
            self.priority,
            self.rank.unwrap_or(u32::MAX),
            self.sequence,
        )
    }

    fn critical(&self) -> bool {
        self.class < 2
    }

    fn steered(&self) -> bool {
        !self.exclude_servers.is_empty() || self.avoid_server.is_some()
    }
}

// The class the queue documents for an item: critical, promoted recovery,
// first article, ordinary.
fn class_of(completion_critical: bool, is_recovery: bool, first_article: bool) -> u8 {
    match (completion_critical, is_recovery, first_article) {
        (true, false, _) => 0,
        (true, true, _) => 1,
        (false, _, true) => 2,
        (false, _, false) => 3,
    }
}

// The expectations of the items queued, with the two sequences the queue
// hands out: insertion order counting up, and a first article some server
// has refused counting down ahead of it.
struct Expectations {
    items: HashMap<SegmentId, Expected>,
    first_articles: HashSet<SegmentId>,
    next_sequence: u64,
    next_ahead_sequence: u64,
    // The files the queue has held an item of, and the rank last given each
    // file's ordinary items with the priority it was given at.
    files: HashSet<NzbFileId>,
    file_ranks: HashMap<NzbFileId, (u32, u32)>,
}

impl Expectations {
    fn new() -> Self {
        Self {
            items: HashMap::new(),
            first_articles: HashSet::new(),
            next_sequence: SEQUENCE_START,
            next_ahead_sequence: SEQUENCE_START,
            files: HashSet::new(),
            file_ranks: HashMap::new(),
        }
    }

    fn sequence_for(&mut self, segment_id: SegmentId, exclude: weaver_nntp::ServerSet) -> u64 {
        let first = self.first_articles.contains(&segment_id);
        if walks_ahead(first, exclude) && self.next_ahead_sequence > 0 {
            self.next_ahead_sequence -= 1;
            self.next_ahead_sequence
        } else {
            self.next_sequence += 1;
            self.next_sequence - 1
        }
    }

    fn put(&mut self, item: &QueueItem) {
        self.put_from(item, None);
    }

    // An item put in, `taken` what was expected of it when it was taken: one
    // a server refused since then, other than a first article walking ahead,
    // goes back to its sequence, and keeps its rank, or takes its file's
    // newer one, while its class and priority are those it left under.
    fn put_from(&mut self, item: &QueueItem, taken: Option<Expected>) {
        let first = self.first_articles.contains(&item.segment_id);
        let class = class_of(item.completion_critical, item.is_recovery, first);
        let refused = taken.filter(|taken| {
            !walks_ahead(first, item.exclude_servers)
                && !item
                    .exclude_servers
                    .difference(taken.exclude_servers)
                    .is_empty()
        });
        let (sequence, rank) = match refused {
            Some(taken) => {
                let rank = (class == taken.class && item.priority == taken.priority)
                    .then(|| {
                        self.file_ranks
                            .get(&item.segment_id.file_id)
                            .filter(|(priority, _)| class == 3 && *priority == item.priority)
                            .map(|(_, rank)| *rank)
                            .or(taken.rank)
                    })
                    .flatten();
                (taken.sequence, rank)
            }
            None => (
                self.sequence_for(item.segment_id, item.exclude_servers),
                None,
            ),
        };
        self.files.insert(item.segment_id.file_id);
        let expected = Expected {
            class,
            priority: item.priority,
            rank,
            sequence,
            byte_estimate: item.byte_estimate,
            retry_count: item.retry_count,
            is_recovery: item.is_recovery,
            exclude_servers: item.exclude_servers,
            avoid_server: item.avoid_server,
        };
        assert!(self.items.insert(item.segment_id, expected).is_none());
    }

    // Every expected item, in the order the queue documents.
    fn in_order(&self) -> Vec<(SegmentId, Expected)> {
        let mut items: Vec<_> = self.items.iter().map(|(id, item)| (*id, *item)).collect();
        items.sort_by_key(|(_, item)| item.place());
        items
    }

    // The first expected item, in that order, that `admits` takes.
    fn first(&self, admits: impl Fn(SegmentId, &Expected) -> bool) -> Option<SegmentId> {
        self.items
            .iter()
            .filter(|(id, item)| admits(**id, item))
            .min_by_key(|(_, item)| item.place())
            .map(|(id, _)| *id)
    }
}

// A predicate the queue and the expectations are both asked, chosen by the
// seed: by file, by size, by class, by server.
#[derive(Clone, Copy)]
struct Predicate {
    kind: u64,
    server: usize,
    modulus: u32,
}

impl Predicate {
    fn draw(rng: &mut Rng) -> Self {
        Self {
            kind: rng.below(5),
            server: rng.below(3) as usize,
            modulus: 2 + rng.below(4) as u32,
        }
    }

    fn admits(
        self,
        segment_id: SegmentId,
        byte_estimate: u32,
        is_recovery: bool,
        critical: bool,
        exclude_servers: weaver_nntp::ServerSet,
        avoid_server: Option<usize>,
    ) -> bool {
        match self.kind {
            0 => true,
            1 => !segment_id.file_id.file_index.is_multiple_of(self.modulus),
            2 => !byte_estimate.is_multiple_of(self.modulus),
            3 => !is_recovery && critical == self.modulus.is_multiple_of(2),
            _ => !exclude_servers.contains(self.server) && avoid_server != Some(self.server),
        }
    }

    fn admits_queued(self, work: &QueuedWork<'_>) -> bool {
        self.admits(
            work.segment_id,
            work.byte_estimate,
            work.is_recovery,
            work.completion_critical,
            work.exclude_servers,
            work.avoid_server,
        )
    }

    fn admits_expected(self, segment_id: SegmentId, item: &Expected) -> bool {
        self.admits(
            segment_id,
            item.byte_estimate,
            item.is_recovery,
            item.critical(),
            item.exclude_servers,
            item.avoid_server,
        )
    }
}

// The queue's own counts against the expectations, and against a walk of
// the queue.
fn assert_counts(queue: &DownloadQueue, expected: &Expectations, files: u32, at: &str) {
    assert!(queue.counts_match_a_walk(), "{at}");
    assert_eq!(queue.len(), expected.items.len(), "{at}");
    let critical = expected
        .items
        .values()
        .filter(|item| item.critical())
        .count();
    assert_eq!(queue.len_in_class(true), critical, "{at}");
    assert_eq!(
        queue.len_in_class(false),
        expected.items.len() - critical,
        "{at}"
    );
    assert_eq!(
        queue.recovery_work_count(),
        expected
            .items
            .values()
            .filter(|item| item.is_recovery)
            .count(),
        "{at}"
    );
    assert_eq!(
        queue.excluded_work_count(),
        expected
            .items
            .values()
            .filter(|item| item.steered())
            .count(),
        "{at}"
    );
    for file in 0..files {
        let file_id = segment(file, 0).file_id;
        assert_eq!(
            queue.queued_count_for_file(file_id) as usize,
            expected
                .items
                .keys()
                .filter(|id| id.file_id == file_id)
                .count(),
            "{at}"
        );
    }
    for class in [true, false] {
        assert_eq!(
            queue.peek_in_class(class).map(|work| work.segment_id),
            expected.first(|_, item| item.critical() == class),
            "{at}"
        );
    }
}

// An item handed out, against what was expected of it.
fn assert_handed_out(item: &QueueItem, expected: &Expected, at: &str) {
    assert_eq!(item.priority, expected.priority, "{at}");
    assert_eq!(item.byte_estimate, expected.byte_estimate, "{at}");
    assert_eq!(item.retry_count, expected.retry_count, "{at}");
    assert_eq!(item.is_recovery, expected.is_recovery, "{at}");
    assert_eq!(item.completion_critical, expected.critical(), "{at}");
    assert_eq!(item.exclude_servers, expected.exclude_servers, "{at}");
    assert_eq!(item.avoid_server, expected.avoid_server, "{at}");
}

// The flags and priority of a class, as the root's moves set them.
fn classify(rng: &mut Rng) -> (bool, bool, u32) {
    match rng.below(4) {
        0 => (true, false, 10),
        1 => (true, true, 10),
        2 => (false, true, 10),
        _ => (false, false, 3),
    }
}

fn run(seed: u64, steps: usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let files = 1 + rng.below(12) as u32;
    let lengths: Vec<u32> = (0..files).map(|_| 1 + rng.below(40) as u32).collect();
    let groups: Vec<Arc<[String]>> = (0..files)
        .map(|file| Arc::from(vec![format!("alt.binaries.{file}")]))
        .collect();
    let mut queue = DownloadQueue::new();
    let mut expected = Expectations::new();

    // Built as a job's queue is: every article in posted order, the first of
    // some files known first, some articles already in hand.
    for file in 0..files {
        if rng.chance(50) {
            let id = segment(file, 0);
            queue.note_first_article(id);
            expected.first_articles.insert(id);
        }
        for ordinal in 0..lengths[file as usize] {
            if rng.chance(10) {
                continue;
            }
            let id = segment(file, ordinal);
            let bytes = 1_000 + rng.below(800_000) as u32;
            queue.push_article(id, &groups[file as usize], 10, bytes);
            let sequence = expected.sequence_for(id, weaver_nntp::ServerSet::EMPTY);
            expected.files.insert(id.file_id);
            let first = expected.first_articles.contains(&id);
            expected.items.insert(
                id,
                Expected {
                    class: class_of(false, false, first),
                    priority: 10,
                    rank: None,
                    sequence,
                    byte_estimate: bytes,
                    retry_count: 0,
                    is_recovery: false,
                    exclude_servers: weaver_nntp::ServerSet::EMPTY,
                    avoid_server: None,
                },
            );
        }
    }
    assert_counts(&queue, &expected, files, &format!("seed {seed} built"));

    let mut in_flight: Vec<(QueueItem, Expected)> = Vec::new();
    let mut handed_out = 0usize;
    let random_segment = |rng: &mut Rng| {
        let file = rng.below(u64::from(files)) as u32;
        segment(file, rng.below(u64::from(lengths[file as usize])) as u32)
    };

    for step in 1..=steps {
        let at = format!("seed {seed} step {step}");
        let predicate = Predicate::draw(&mut rng);
        match rng.below(10) {
            0..=3 => {
                // Dispatch: the first item the predicate takes, or the head.
                let (item, want) = if rng.chance(25) {
                    (queue.pop(), expected.first(|_, _| true))
                } else {
                    (
                        queue.pop_first_matching(|work| predicate.admits_queued(work)),
                        expected.first(|id, item| predicate.admits_expected(id, item)),
                    )
                };
                assert_eq!(item.as_ref().map(|item| item.segment_id), want, "{at}");
                if let Some(item) = item {
                    let wanted = expected.items.remove(&item.segment_id).unwrap();
                    assert_handed_out(&item, &wanted, &at);
                    handed_out += 1;
                    in_flight.push((item, wanted));
                }
            }
            4 | 5 => {
                // Work back from dispatch: retried, steered, reclassed.
                if in_flight.is_empty() {
                    continue;
                }
                let index = rng.below(in_flight.len() as u64) as usize;
                let (mut item, taken) = in_flight.swap_remove(index);
                if rng.chance(50) {
                    item.retry_count += 1;
                }
                if rng.chance(30) {
                    item.exclude_servers.insert(rng.below(3) as usize);
                }
                if rng.chance(30) {
                    item.avoid_server = Some(rng.below(3) as usize);
                }
                if rng.chance(20) {
                    (item.completion_critical, item.is_recovery, item.priority) =
                        classify(&mut rng);
                }
                expected.put_from(&item, Some(taken));
                queue.push(item);
            }
            6 => {
                // A file's lowest article becomes known as its first.
                let id = segment(rng.below(u64::from(files)) as u32, 0);
                queue.note_first_article(id);
                expected.first_articles.insert(id);
            }
            7 => {
                // A round of the root's moves: the moved articles leave the
                // queue in dispatch order, take their new class and go back.
                let ids: HashSet<SegmentId> = (0..1 + rng.below(6))
                    .map(|_| random_segment(&mut rng))
                    .collect();
                let (critical, is_recovery, priority) = classify(&mut rng);
                let taken = queue.extract_segments(ids.iter().copied());
                let want: Vec<SegmentId> = expected
                    .in_order()
                    .into_iter()
                    .map(|(id, _)| id)
                    .filter(|id| ids.contains(id))
                    .collect();
                assert_eq!(
                    taken.iter().map(|item| item.segment_id).collect::<Vec<_>>(),
                    want,
                    "{at}"
                );
                for mut item in taken {
                    let wanted = expected.items.remove(&item.segment_id).unwrap();
                    assert_handed_out(&item, &wanted, &at);
                    item.completion_critical |= critical;
                    item.is_recovery |= is_recovery;
                    item.priority = priority;
                    expected.put(&item);
                    queue.push(item);
                }
            }
            8 => {
                // New priorities and ranks for named segments: each keeps
                // its class and its sequence.
                let moves: Vec<(SegmentId, u32, Option<u32>)> = (0..1 + rng.below(6))
                    .map(|_| {
                        let rank = rng.chance(70).then(|| rng.below(5) as u32);
                        (random_segment(&mut rng), 3 + rng.below(2) as u32 * 7, rank)
                    })
                    .collect();
                let mut changed = 0;
                for (id, priority, rank) in &moves {
                    if let Some(item) = expected.items.get_mut(id)
                        && (item.priority, item.rank) != (*priority, *rank)
                    {
                        (item.priority, item.rank) = (*priority, *rank);
                        changed += 1;
                    }
                }
                assert_eq!(
                    queue.reprioritize_segments(moves.iter().copied()),
                    changed,
                    "{at}"
                );
            }
            _ => {
                // A rank for a file's ordinary items at one priority.
                let file = segment(rng.below(u64::from(files)) as u32, 0).file_id;
                let rank = rng.below(8) as u32;
                let priority = if rng.chance(80) { 10 } else { 3 };
                if expected.files.contains(&file) {
                    expected.file_ranks.insert(file, (priority, rank));
                }
                let mut changed = 0;
                for (id, item) in &mut expected.items {
                    if id.file_id == file
                        && item.class == 3
                        && item.priority == priority
                        && item.rank != Some(rank)
                    {
                        item.rank = Some(rank);
                        changed += 1;
                    }
                }
                assert_eq!(
                    queue.rank_ordinary_file(file, priority, rank),
                    changed,
                    "{at}"
                );
            }
        }
        assert_counts(&queue, &expected, files, &at);
    }

    // Whatever is left comes out in the documented order.
    let left: Vec<SegmentId> = queue
        .drain_all()
        .iter()
        .map(|item| item.segment_id)
        .collect();
    let want: Vec<SegmentId> = expected.in_order().into_iter().map(|(id, _)| id).collect();
    assert_eq!(left, want, "seed {seed}");
    expected.items.clear();
    assert_counts(&queue, &expected, files, &format!("seed {seed} drained"));
    assert!(handed_out > 0, "seed {seed}");
}

#[test]
fn seeded_operations_keep_the_queues_counts_and_its_documented_order() {
    for seed in 0..200 {
        run(seed, 600);
    }
}
