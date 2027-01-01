// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Hashing fresh article bytes for the recovery sets that want them, where
// the article is decoded and off the pipeline actor. A job keeps its root
// sets' hashers by posted file and replaces a set's entries only when that
// set's answer changes; a lease carries the entries of the files it leases.
// What the hashers make goes to the actor with the article, which hands it
// to each set only when it places those bytes fresh where they were hashed.

use std::sync::Arc;

use weaver_graph::{ByteRange, Hashed, Hashing, MemberId, NodeId};

use crate::pipeline::{DecodeResult, SegmentEncoding};

// The hashers of one posted file: each a set, the member of it the file
// is, and its hasher. Immutable once made: a set whose answer changes has
// the file's entries made again.
pub type FileHashers = Arc<[(NodeId, MemberId, Arc<dyn Hashing>)]>;

// The hashers of the files one lease holds articles of, by posted file. A
// lease is cut from few files, so it is looked up in place.
#[derive(Default)]
pub struct HashingSnapshot {
    files: Vec<(u32, FileHashers)>,
}

impl HashingSnapshot {
    pub fn holds(&self, file_index: u32) -> bool {
        self.files.iter().any(|(file, _)| *file == file_index)
    }

    pub fn insert(&mut self, file_index: u32, hashers: FileHashers) {
        if !self.holds(file_index) {
            self.files.push((file_index, hashers));
        }
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub fn of(&self, file_index: u32) -> &[(NodeId, MemberId, Arc<dyn Hashing>)] {
        self.files
            .iter()
            .find(|(file, _)| *file == file_index)
            .map_or(&[], |(_, hashers)| hashers)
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
    // Where the bytes end no file can: the article's placement is refused
    // for it, and no hash is made. Every offset below stays short of the end.
    if offset.checked_add(len).is_none() {
        return;
    }
    let mut results = Vec::new();
    let mut at = offset;
    result.data.for_each_slice(|bytes| {
        let range = ByteRange::at(at, bytes.len() as u64);
        for (set, member, hashing) in hashers {
            // A hasher that is off for its member makes nothing.
            let made = hashing.hash(at, bytes);
            if !made.is_empty() {
                results.push((*set, *member, range, made));
            }
        }
        at += bytes.len() as u64;
    });
    result.hashed = (!results.is_empty()).then(|| {
        Box::new(ArticleHashes {
            offset,
            len,
            results,
        })
    });
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::pipeline::decode::{
        ExpectedSegmentLayout, YencLayoutMismatch, validate_yenc_layout,
    };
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
            hashed: None,
        }
    }

    fn snapshot(file_index: u32) -> (HashingSnapshot, Arc<Counting>) {
        let counting = Arc::new(Counting::default());
        let mut snapshot = HashingSnapshot::default();
        let entries: FileHashers = Arc::new([(
            NodeId(9),
            MemberId(file_index),
            counting.clone() as Arc<dyn Hashing>,
        )]);
        snapshot.insert(file_index, entries);
        (snapshot, counting)
    }

    #[test]
    fn a_verified_yenc_article_is_hashed_at_its_stated_offset() {
        let (snapshot, counting) = snapshot(2);
        let mut result = article(2, Some(101), b"bytes");
        hash_decoded(&snapshot, &mut result);
        assert_eq!(counting.0.load(Ordering::Relaxed), 1);
        let hashed = result.hashed.as_mut().expect("hashed");
        assert_eq!((hashed.offset, hashed.len), (100, 5));
        let (set, member, range, made) = hashed.results.pop().expect("one hash");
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
            assert!(result.hashed.is_none());
        }
        let mut uu = article(2, Some(1), b"bytes");
        uu.encoding = SegmentEncoding::Uu(UuSegmentFacts {
            damaged: false,
            ended: false,
        });
        hash_decoded(&snapshot, &mut uu);
        assert!(uu.hashed.is_none());
        assert_eq!(counting.0.load(Ordering::Relaxed), 0);
    }

    // A part that states it starts at the last offset there is, its bytes
    // running past it: hashed nowhere, and then refused where it is placed.
    #[test]
    fn an_article_stated_to_end_past_every_offset_is_not_hashed_and_then_refused() {
        let (snapshot, counting) = snapshot(2);
        let mut result = article(2, Some(u64::MAX), b"ab");
        hash_decoded(&snapshot, &mut result);
        assert!(result.hashed.is_none());
        assert_eq!(counting.0.load(Ordering::Relaxed), 0);
        let expected = ExpectedSegmentLayout {
            max_file_offset: 1 << 20,
            max_file_size: 1 << 20,
            max_decoded_size: 1 << 20,
            part: 1,
            total: 1,
        };
        assert!(matches!(
            validate_yenc_layout(expected, result.yenc_layout, result.data.len_bytes(), None),
            Err(YencLayoutMismatch::EndAboveDeclaredFileSize)
        ));
    }

    #[test]
    fn a_job_with_no_hashing_hashes_nothing() {
        let snapshot = HashingSnapshot::default();
        let mut result = article(0, Some(1), b"bytes");
        hash_decoded(&snapshot, &mut result);
        assert!(result.hashed.is_none());
    }
}
