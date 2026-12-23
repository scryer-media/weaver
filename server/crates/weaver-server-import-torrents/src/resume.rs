// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The resume data: each key's conversion, and what is left out.

use std::collections::{HashMap, HashSet};

use crate::bencode::{Dict, Value};
use crate::error::{Blob, Bound, TorrentImportError as Error};
use crate::keys::ResumeKey;
use crate::metainfo::{self, Metainfo};
use crate::torrent::{
    ContentLayout, FilePriority, ImportedTorrent, Metadata, Ratio, ShareLimit, ShareLimitAction,
    SkipReason, SkippedKey, SkippedName, TorrentState, UnknownName,
};
use crate::tracker_url::TrackerUrl;
use crate::{
    MAX_FILES, MAX_RESUME_BYTES, MAX_RESUME_KEYS, MAX_TAGS, MAX_TRACKER_TIERS, MAX_TRACKERS,
    MAX_URL_SEEDS,
};

pub(crate) struct ResumeData<'a> {
    values: HashMap<ResumeKey, Value<'a>>,
    skipped: Vec<SkippedKey>,
}

/// How `pieces` counts, by `file-version`.
#[derive(Clone, Copy)]
enum PieceFormat {
    BytePerPiece,
    BitPerPiece,
}

/// Why `key` is left out of the description; None for one it is made of.
fn skip_reason(key: ResumeKey) -> Option<SkipReason> {
    use ResumeKey as K;
    match key {
        // libtorrent src/read_resume_data.cpp:440-466
        K::Peers | K::Peers6 | K::BannedPeers | K::BannedPeers6 => Some(SkipReason::PeerList),
        // libtorrent src/read_resume_data.cpp:165-240, :381-435, :469-487.
        // `pieces` is read for `have_all` alone.
        K::Pieces | K::Verified | K::Unfinished | K::PiecePriority | K::Trees => {
            Some(SkipReason::PieceState)
        }
        // libtorrent src/read_resume_data.cpp:246-257
        K::FinishedTime
        | K::LastSeenComplete
        | K::LastDownload
        | K::LastUpload
        | K::NumComplete
        | K::NumIncomplete
        | K::NumDownloaded => Some(SkipReason::TransientStatistic),
        // libtorrent src/read_resume_data.cpp:77, :108, :117-119, :260-293
        K::Allocation
        | K::ApplyIpFilter
        | K::Comment
        | K::CreatedBy
        | K::CreationDate
        | K::DisableDht
        | K::DisableLsd
        | K::DisablePex
        | K::DisableV1Hashes
        | K::I2p
        | K::LibtorrentVersion
        | K::MaxConnections
        | K::MaxUploads
        | K::Name
        | K::PartFileDir
        | K::RootCertificate
        | K::ShareMode
        | K::StopWhenReady
        | K::UploadMode
        | K::Url
        // bencoderesumedatastorage.cpp:305, :306, :316, :348-355
        | K::QbtComment
        | K::QbtSeedStatus
        | K::QbtShareLimitsMode
        | K::QbtSslCertificate
        | K::QbtSslDhParams
        | K::QbtSslPrivateKey
        | K::QbtStopCondition => Some(SkipReason::UnknownKey),
        K::ActiveTime
        | K::AddedTime
        | K::AutoManaged
        | K::CompletedTime
        | K::DownloadRateLimit
        | K::FileFormat
        | K::FilePriority
        | K::FileVersion
        | K::Info
        | K::InfoHash
        | K::InfoHash2
        | K::MappedFiles
        | K::Paused
        | K::QbtCategory
        | K::QbtContentLayout
        | K::QbtDownloadPath
        | K::QbtFirstLastPiecePriority
        | K::QbtHasRootFolder
        | K::QbtInactiveSeedingTimeLimit
        | K::QbtName
        | K::QbtRatioLimit
        | K::QbtSavePath
        | K::QbtSeedingTimeLimit
        | K::QbtShareLimitAction
        | K::QbtTags
        | K::SavePath
        | K::SeedMode
        | K::SeedingTime
        | K::SequentialDownload
        | K::SuperSeeding
        | K::TotalDownloaded
        | K::TotalUploaded
        | K::Trackers
        | K::UploadRateLimit
        | K::UrlList => None,
    }
}

impl<'a> ResumeData<'a> {
    pub(crate) fn read(blob: &'a [u8]) -> Result<Self, Error> {
        let root = metainfo::root(blob, Blob::ResumeData, MAX_RESUME_BYTES)?;
        let mut seen = HashSet::new();
        let mut values = HashMap::new();
        let mut skipped = Vec::new();
        for (name, value) in root.entries() {
            // The first of a repeated key is the one read (libtorrent
            // src/bdecode.cpp:591).
            if !seen.insert(name) {
                continue;
            }
            if seen.len() > MAX_RESUME_KEYS {
                return Err(Error::TooMany(Bound::ResumeKeys));
            }
            match ResumeKey::from_name(name) {
                Some(key) => {
                    values.insert(key, value);
                    skipped.extend(skip_reason(key).map(|reason| SkippedKey {
                        key: SkippedName::Known(key),
                        reason,
                    }));
                }
                None => skipped.push(SkippedKey {
                    key: SkippedName::Other(UnknownName(
                        String::from_utf8_lossy(name).into_owned(),
                    )),
                    reason: SkipReason::UnknownKey,
                }),
            }
        }
        Ok(Self { values, skipped })
    }

    /// The info dictionary, which libtorrent reads from the resume data when
    /// it holds one (src/read_resume_data.cpp:121). qBittorrent 5 moves it to
    /// the torrent blob (bencoderesumedatastorage.cpp:558); 4.1 left a copy.
    pub(crate) fn info(&self) -> Result<Option<Dict<'a>>, Error> {
        match self.values.get(&ResumeKey::Info) {
            None => Ok(None),
            Some(Value::Dict(info)) => Ok(Some(*info)),
            Some(_) => Err(wrong_type(ResumeKey::Info)),
        }
    }

    pub(crate) fn describe(self, metainfo: Option<Metainfo>) -> Result<ImportedTorrent, Error> {
        let piece_format = self.piece_format()?;
        let (info_hash_v1, info_hash_v2) = self.info_hashes(metainfo.as_ref())?;
        let piece_count = metainfo.as_ref().map(|metainfo| metainfo.piece_count);

        // An empty save path is automatic management, and then the download
        // path is not read (bencoderesumedatastorage.cpp:320-327).
        let save_path = self.text(ResumeKey::QbtSavePath)?;
        let auto_managed = save_path.is_none();
        let download_path = match auto_managed {
            true => None,
            false => self.text(ResumeKey::QbtDownloadPath)?,
        };
        let file_priorities = self.file_priorities()?;

        Ok(ImportedTorrent {
            info_hash_v1,
            info_hash_v2,
            metadata: match metainfo {
                Some(_) => Metadata::Present,
                None => Metadata::Missing,
            },
            private: metainfo.map(|metainfo| metainfo.private),
            // bencoderesumedatastorage.cpp:304
            name: self.text(ResumeKey::QbtName)?,
            // bencoderesumedatastorage.cpp:416-419, torrentimpl.cpp:617
            current_path: self
                .text(ResumeKey::SavePath)?
                .ok_or(Error::MissingKey(ResumeKey::SavePath.into()))?,
            save_path,
            download_path,
            auto_managed,
            content_layout: self.content_layout()?,
            // bencoderesumedatastorage.cpp:303
            category: self.text(ResumeKey::QbtCategory)?,
            tags: self.tags()?,
            state: self.state()?,
            // libtorrent src/read_resume_data.cpp:280
            sequential: self.flag(ResumeKey::SequentialDownload, false)?,
            // bencoderesumedatastorage.cpp:307
            first_last_piece_priority: self.flag(ResumeKey::QbtFirstLastPiecePriority, false)?,
            // libtorrent src/read_resume_data.cpp:275
            super_seeding: self.flag(ResumeKey::SuperSeeding, false)?,
            ratio_limit: self.ratio_limit()?,
            // bencoderesumedatastorage.cpp:314
            seeding_time_limit: self.minutes(ResumeKey::QbtSeedingTimeLimit)?,
            // bencoderesumedatastorage.cpp:315
            inactive_seeding_time_limit: self.minutes(ResumeKey::QbtInactiveSeedingTimeLimit)?,
            // bencoderesumedatastorage.cpp:317
            share_limit_action: self
                .text(ResumeKey::QbtShareLimitAction)?
                .map_or(ShareLimitAction::UseGlobal, |name| {
                    ShareLimitAction::from_stored(&name)
                }),
            // libtorrent src/read_resume_data.cpp:262-263
            upload_limit: self.speed_limit(ResumeKey::UploadRateLimit)?,
            download_limit: self.speed_limit(ResumeKey::DownloadRateLimit)?,
            // libtorrent src/read_resume_data.cpp:242-247
            total_uploaded: self.count(ResumeKey::TotalUploaded)?,
            total_downloaded: self.count(ResumeKey::TotalDownloaded)?,
            active_time: self.count(ResumeKey::ActiveTime)?,
            seeding_time: self.count(ResumeKey::SeedingTime)?,
            // libtorrent src/read_resume_data.cpp:307-308
            added_time: self.time(ResumeKey::AddedTime)?,
            completed_time: self.time(ResumeKey::CompletedTime)?,
            have_all: self.have_all(piece_format, piece_count, &file_priorities)?,
            piece_count,
            file_priorities,
            renamed_files: self.renamed_files()?,
            trackers: self.trackers()?,
            url_seeds: self.url_seeds()?,
            skipped: self.skipped,
        })
    }

    // libtorrent src/read_resume_data.cpp:84-97
    fn piece_format(&self) -> Result<PieceFormat, Error> {
        match self.bytes(ResumeKey::FileFormat)? {
            Some(b"libtorrent resume file") => {}
            Some(_) => return Err(Error::InvalidValue(ResumeKey::FileFormat.into())),
            None => return Err(Error::MissingKey(ResumeKey::FileFormat.into())),
        }
        match self.int(ResumeKey::FileVersion)? {
            None | Some(1) => Ok(PieceFormat::BytePerPiece),
            Some(2) => Ok(PieceFormat::BitPerPiece),
            Some(_) => Err(Error::InvalidValue(ResumeKey::FileVersion.into())),
        }
    }

    // libtorrent src/read_resume_data.cpp:99-113; the check of the pair is at
    // bencoderesumedatastorage.cpp:406. A hash the resume data does not have
    // is written as zeros.
    fn info_hashes(
        &self,
        metainfo: Option<&Metainfo>,
    ) -> Result<(Option<[u8; 20]>, Option<[u8; 32]>), Error> {
        let v1 = self.hash::<20>(ResumeKey::InfoHash)?;
        let v2 = self.hash::<32>(ResumeKey::InfoHash2)?;
        let Some(metainfo) = metainfo else {
            return match (v1, v2) {
                (None, None) => Err(Error::MissingKey(ResumeKey::InfoHash.into())),
                saved => Ok(saved),
            };
        };
        if (v1.is_some() && v1 != metainfo.v1) || (v2.is_some() && v2 != metainfo.v2) {
            return Err(Error::InfoHashMismatch);
        }
        Ok((metainfo.v1, metainfo.v2))
    }

    fn hash<const N: usize>(&self, key: ResumeKey) -> Result<Option<[u8; N]>, Error> {
        match self.bytes(key)? {
            None => Ok(None),
            Some(bytes) => <[u8; N]>::try_from(bytes)
                .map(|hash| Some(hash).filter(|hash| hash.iter().any(|&byte| byte != 0)))
                .map_err(|_| Error::InvalidValue(key.into())),
        }
    }

    // bencoderesumedatastorage.cpp:331-341: an older torrent has
    // `qBt-hasRootFolder` instead of the layout.
    fn content_layout(&self) -> Result<ContentLayout, Error> {
        if let Some(name) = self.text(ResumeKey::QbtContentLayout)? {
            return Ok(ContentLayout::from_stored(&name));
        }
        Ok(match self.int(ResumeKey::QbtHasRootFolder)? {
            None => ContentLayout::Unknown,
            Some(0) => ContentLayout::NoSubfolder,
            Some(_) => ContentLayout::Original,
        })
    }

    // bencoderesumedatastorage.cpp:421-423. Both flags are set when absent
    // (libtorrent torrent_flags.hpp:309, src/read_resume_data.cpp:37).
    fn state(&self) -> Result<TorrentState, Error> {
        let paused = self.flag(ResumeKey::Paused, true)?;
        let queued = self.flag(ResumeKey::AutoManaged, true)?;
        Ok(match (paused, queued) {
            (true, false) => TorrentState::Stopped,
            (true | false, true) => TorrentState::Running,
            (false, false) => TorrentState::ForcedRunning,
        })
    }

    // bencoderesumedatastorage.cpp:309-313: thousandths, or in an older file
    // the ratio itself as text.
    fn ratio_limit(&self) -> Result<ShareLimit<Ratio>, Error> {
        let key = ResumeKey::QbtRatioLimit;
        let thousandths = match self.values.get(&key) {
            None | Some(Value::Bytes(b"")) => return Ok(ShareLimit::UseGlobal),
            Some(Value::Int(thousandths)) => *thousandths,
            Some(Value::Bytes(text)) => {
                let ratio = std::str::from_utf8(text)
                    .ok()
                    .and_then(|text| text.parse::<f64>().ok())
                    .filter(|ratio| ratio.is_finite())
                    .ok_or(Error::InvalidValue(key.into()))?;
                (ratio * 1000.0).round() as i64
            }
            Some(Value::List(_) | Value::Dict(_)) => return Err(wrong_type(key)),
        };
        Ok(ShareLimit::from_stored_ratio(thousandths))
    }

    fn minutes(&self, key: ResumeKey) -> Result<ShareLimit<u64>, Error> {
        Ok(self
            .int(key)?
            .map_or(ShareLimit::UseGlobal, ShareLimit::from_stored_minutes))
    }

    // `cleanLimitValue` (torrentimpl.cpp:299): negative and the largest int
    // are no limit, and so is the 0 it turns them into.
    fn speed_limit(&self, key: ResumeKey) -> Result<Option<u64>, Error> {
        const NO_LIMIT: u64 = i32::MAX as u64;
        Ok(self
            .int(key)?
            .and_then(|limit| u64::try_from(limit).ok())
            .filter(|&limit| limit != 0 && limit != NO_LIMIT))
    }

    // libtorrent src/read_resume_data.cpp:381-415. With no piece state, seed
    // mode is the claim, unless a file is not wanted (src/torrent.cpp:411).
    fn have_all(
        &self,
        format: PieceFormat,
        piece_count: Option<u32>,
        priorities: &[FilePriority],
    ) -> Result<bool, Error> {
        let seed_mode = self.flag(ResumeKey::SeedMode, false)?;
        let pieces = self.bytes(ResumeKey::Pieces)?;
        let Some(count) = piece_count.and_then(|count| usize::try_from(count).ok()) else {
            return Ok(false);
        };
        let Some(pieces) = pieces else {
            return Ok(seed_mode && !priorities.contains(&FilePriority::DoNotDownload));
        };
        Ok(match format {
            PieceFormat::BytePerPiece => pieces
                .get(..count)
                .is_some_and(|pieces| pieces.iter().all(|piece| piece & 1 == 1)),
            PieceFormat::BitPerPiece => {
                let (whole, rest) = (count / 8, count % 8);
                let last = !(0xff_u8 >> rest);
                pieces
                    .get(..whole)
                    .is_some_and(|pieces| pieces.iter().all(|&byte| byte == 0xff))
                    && (rest == 0 || pieces.get(whole).is_some_and(|byte| byte & last == last))
            }
        })
    }

    // libtorrent src/read_resume_data.cpp:312-331
    fn file_priorities(&self) -> Result<Vec<FilePriority>, Error> {
        let key = ResumeKey::FilePriority;
        let mut priorities = Vec::new();
        for value in self.items(key)? {
            let Value::Int(priority) = value else {
                return Err(wrong_type(key));
            };
            push(
                &mut priorities,
                FilePriority::from_stored(priority),
                MAX_FILES,
                Bound::Files,
            )?;
        }
        Ok(priorities)
    }

    // libtorrent src/read_resume_data.cpp:296-305: an empty name is a file
    // that was not renamed.
    fn renamed_files(&self) -> Result<Vec<Option<String>>, Error> {
        let key = ResumeKey::MappedFiles;
        let mut names = Vec::new();
        for value in self.items(key)? {
            let name = Some(text(value, key)?).filter(|name| !name.is_empty());
            push(&mut names, name.map(str::to_owned), MAX_FILES, Bound::Files)?;
        }
        Ok(names)
    }

    // bencoderesumedatastorage.cpp:357-365; an empty tag is not one
    // (src/base/tag.cpp:55).
    fn tags(&self) -> Result<Vec<String>, Error> {
        let key = ResumeKey::QbtTags;
        let mut tags = Vec::new();
        for value in self.items(key)? {
            let tag = text(value, key)?;
            if !tag.is_empty() {
                push(&mut tags, tag.to_owned(), MAX_TAGS, Bound::Tags)?;
            }
        }
        Ok(tags)
    }

    // libtorrent src/read_resume_data.cpp:334-360. A tier number no tracker
    // has is written as an empty list (src/write_resume_data.cpp:44).
    fn trackers(&self) -> Result<Vec<Vec<TrackerUrl>>, Error> {
        let key = ResumeKey::Trackers;
        let mut tiers = Vec::new();
        let mut count = 0;
        for value in self.items(key)? {
            let Value::List(saved) = value else {
                return Err(wrong_type(key));
            };
            let mut tier = Vec::new();
            for value in saved.iter() {
                let url = text(value, key)?;
                if url.is_empty() {
                    continue;
                }
                count += 1;
                if count > MAX_TRACKERS {
                    return Err(Error::TooMany(Bound::Trackers));
                }
                tier.push(TrackerUrl::new(url));
            }
            if !tier.is_empty() {
                push(&mut tiers, tier, MAX_TRACKER_TIERS, Bound::TrackerTiers)?;
            }
        }
        Ok(tiers)
    }

    // libtorrent src/read_resume_data.cpp:366-378
    fn url_seeds(&self) -> Result<Vec<TrackerUrl>, Error> {
        let key = ResumeKey::UrlList;
        let mut seeds = Vec::new();
        for value in self.items(key)? {
            let url = text(value, key)?;
            if !url.is_empty() {
                push(
                    &mut seeds,
                    TrackerUrl::new(url),
                    MAX_URL_SEEDS,
                    Bound::UrlSeeds,
                )?;
            }
        }
        Ok(seeds)
    }

    fn int(&self, key: ResumeKey) -> Result<Option<i64>, Error> {
        match self.values.get(&key) {
            None => Ok(None),
            Some(Value::Int(number)) => Ok(Some(*number)),
            Some(_) => Err(wrong_type(key)),
        }
    }

    fn flag(&self, key: ResumeKey, absent: bool) -> Result<bool, Error> {
        Ok(self.int(key)?.map_or(absent, |flag| flag != 0))
    }

    /// A total. One below zero counts as none.
    fn count(&self, key: ResumeKey) -> Result<u64, Error> {
        Ok(self
            .int(key)?
            .and_then(|count| u64::try_from(count).ok())
            .unwrap_or(0))
    }

    /// A time, which is written as 0 for never.
    fn time(&self, key: ResumeKey) -> Result<Option<i64>, Error> {
        Ok(self.int(key)?.filter(|&time| time > 0))
    }

    fn bytes(&self, key: ResumeKey) -> Result<Option<&'a [u8]>, Error> {
        match self.values.get(&key) {
            None => Ok(None),
            Some(Value::Bytes(bytes)) => Ok(Some(bytes)),
            Some(_) => Err(wrong_type(key)),
        }
    }

    /// A text. An empty one is one that was not set.
    fn text(&self, key: ResumeKey) -> Result<Option<String>, Error> {
        match self.values.get(&key) {
            None => Ok(None),
            Some(value) => {
                let text = text(*value, key)?;
                Ok(Some(text)
                    .filter(|text| !text.is_empty())
                    .map(str::to_owned))
            }
        }
    }

    fn items(&self, key: ResumeKey) -> Result<impl Iterator<Item = Value<'a>> + use<'a>, Error> {
        match self.values.get(&key) {
            None => Ok(None.into_iter().flatten()),
            Some(Value::List(list)) => Ok(Some(list.iter()).into_iter().flatten()),
            Some(_) => Err(wrong_type(key)),
        }
    }
}

fn wrong_type(key: ResumeKey) -> Error {
    Error::WrongType(key.into())
}

fn text<'a>(value: Value<'a>, key: ResumeKey) -> Result<&'a str, Error> {
    match value {
        Value::Bytes(bytes) => std::str::from_utf8(bytes).map_err(|_| Error::NotUtf8(key.into())),
        Value::Int(_) | Value::List(_) | Value::Dict(_) => Err(wrong_type(key)),
    }
}

fn push<T>(list: &mut Vec<T>, item: T, limit: usize, bound: Bound) -> Result<(), Error> {
    if list.len() == limit {
        return Err(Error::TooMany(bound));
    }
    list.push(item);
    Ok(())
}
