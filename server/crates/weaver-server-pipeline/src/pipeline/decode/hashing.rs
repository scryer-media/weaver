// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Hashing fresh article bytes for the recovery sets that want them, where
// the article is decoded and off the pipeline actor. The sets' hashers are
// read from a job's snapshot, which the job replaces only when a set's
// answer changes; what they make goes to the actor with the article, which
// hands it to each set only when it places those bytes fresh where they
// were hashed.

use std::collections::HashMap;
use std::sync::Arc;

use weaver_graph::{ByteRange, Hashed, Hashing, MemberId, NodeId};

use crate::pipeline::{DecodeResult, SegmentEncoding};

// The hashers of a job's root sets, by the posted file whose articles they
// hash: each entry is a set, the member of it the file is, and its hasher.
// Immutable once made; a job holds it behind an `Arc` and makes a new one
// when a set's answer changes.
#[derive(Default)]
pub struct HashingSnapshot {
    files: HashMap<u32, Vec<(NodeId, MemberId, Arc<dyn Hashing>)>>,
}

impl HashingSnapshot {
    pub fn push(&mut self, file_index: u32, set: NodeId, hashing: Arc<dyn Hashing>) {
        self.files
            .entry(file_index)
            .or_default()
            .push((set, MemberId(file_index), hashing));
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub fn of(&self, file_index: u32) -> &[(NodeId, MemberId, Arc<dyn Hashing>)] {
        self.files.get(&file_index).map_or(&[], Vec::as_slice)
    }
}

impl std::fmt::Debug for HashingSnapshot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HashingSnapshot")
            .field("files", &self.files.len())
            .finish()
    }
}

// What the sets' hashers made of one article's bytes, all of them from
// `offset`: each piece with the set and member it is for and the range of
// the member it covers. Empty for an article nothing hashed.
#[derive(Debug, Default)]
pub struct ArticleHashes {
    pub offset: u64,
    pub len: u64,
    pub results: Vec<(NodeId, MemberId, ByteRange, Hashed)>,
}

impl ArticleHashes {
    pub fn is_empty(&self) -> bool {
        self.results.is_empty()
    }
}

// Hash a decoded article for the sets of `snapshot` over its file. Only a
// yEnc article that states its own offset and whose checksum passed is
// hashed: uuencode, an article placed by the one before it and one that is
// damaged or cut short are left as they are.
pub fn hash_decoded(snapshot: &HashingSnapshot, result: &mut DecodeResult) {
    let hashers = snapshot.of(result.segment_id.file_id.file_index);
    if hashers.is_empty()
        || result.encoding != SegmentEncoding::Yenc
        || !result.crc_valid
        || !result.part_crc_verified
        || result.truncation_suspected
    {
        return;
    }
    let Some(offset) = result
        .yenc_layout
        .begin
        .and_then(|begin| begin.checked_sub(1))
    else {
        return;
    };
    let len = result.data.len_bytes() as u64;
    let mut results = Vec::new();
    let mut at = offset;
    result.data.for_each_slice(|bytes| {
        let range = ByteRange::at(at, bytes.len() as u64);
        for (set, member, hashing) in hashers {
            results.push((*set, *member, range, hashing.hash(at, bytes)));
        }
        at += bytes.len() as u64;
    });
    result.hashed = ArticleHashes {
        offset,
        len,
        results,
    };
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::pipeline::{DecodedChunk, UuSegmentFacts, YencLayoutAssertions};
    use weaver_server_base::jobs::ids::{JobId, NzbFileId, SegmentId};

    // Counts its calls and hands back where it was asked to hash.
    #[derive(Default)]
    struct Counting(AtomicUsize);

    impl Hashing for Counting {
        fn hash(&self, offset: u64, bytes: &[u8]) -> Hashed {
            self.0.fetch_add(1, Ordering::Relaxed);
            Hashed::new((offset, bytes.len()))
        }
    }

    fn article(file_index: u32, begin: Option<u64>, bytes: &[u8]) -> DecodeResult {
        DecodeResult {
            segment_id: SegmentId {
                file_id: NzbFileId {
                    job_id: JobId(1),
                    file_index,
                },
                segment_number: 0,
            },
            raw_size: bytes.len() as u64,
            encoding: SegmentEncoding::Yenc,
            yenc_layout: YencLayoutAssertions {
                file_size: 1 << 20,
                part: Some(1),
                total: Some(1),
                begin,
                end: None,
            },
            crc_valid: true,
            truncation_suspected: false,
            part_crc_verified: true,
            part_crc: 0,
            expected_file_crc: None,
            data: DecodedChunk::from(bytes.to_vec()),
            yenc_name: String::new(),
            checkpoint_plan: weaver_yenc::CheckpointPlan::None,
            segments: Vec::new(),
            hashed: ArticleHashes::default(),
        }
    }

    fn snapshot(file_index: u32) -> (HashingSnapshot, Arc<Counting>) {
        let counting = Arc::new(Counting::default());
        let mut snapshot = HashingSnapshot::default();
        snapshot.push(file_index, NodeId(9), counting.clone());
        (snapshot, counting)
    }

    #[test]
    fn a_verified_yenc_article_is_hashed_at_its_stated_offset() {
        let (snapshot, counting) = snapshot(2);
        let mut result = article(2, Some(101), b"bytes");
        hash_decoded(&snapshot, &mut result);
        assert_eq!(counting.0.load(Ordering::Relaxed), 1);
        assert_eq!((result.hashed.offset, result.hashed.len), (100, 5));
        let (set, member, range, made) = result.hashed.results.pop().expect("one hash");
        assert_eq!(
            (set, member, range),
            (NodeId(9), MemberId(2), ByteRange::at(100, 5))
        );
        assert_eq!(made.take::<(u64, usize)>(), Some((100, 5)));
    }

    #[test]
    fn nothing_is_hashed_for_an_article_that_does_not_qualify() {
        let (snapshot, counting) = snapshot(2);
        let cases: [fn(&mut DecodeResult); 6] = [
            |result| result.segment_id.file_id.file_index = 3,
            |result| result.yenc_layout.begin = None,
            |result| result.yenc_layout.begin = Some(0),
            |result| result.crc_valid = false,
            |result| result.part_crc_verified = false,
            |result| result.truncation_suspected = true,
        ];
        for case in cases {
            let mut result = article(2, Some(1), b"bytes");
            case(&mut result);
            hash_decoded(&snapshot, &mut result);
            assert!(result.hashed.is_empty());
        }
        let mut uu = article(2, Some(1), b"bytes");
        uu.encoding = SegmentEncoding::Uu(UuSegmentFacts {
            damaged: false,
            ended: false,
        });
        hash_decoded(&snapshot, &mut uu);
        assert!(uu.hashed.is_empty());
        assert_eq!(counting.0.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_job_with_no_hashing_hashes_nothing() {
        let snapshot = HashingSnapshot::default();
        let mut result = article(0, Some(1), b"bytes");
        hash_decoded(&snapshot, &mut result);
        assert!(result.hashed.is_empty());
    }
}
