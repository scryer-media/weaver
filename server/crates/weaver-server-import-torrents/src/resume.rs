// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The resume data: each key's conversion, and what is left out.

use std::collections::{HashMap, HashSet};

use crate::bencode::{Dict, Value};
use crate::bits::{BitFormat, Bits};
use crate::error::{Blob, Bound, TorrentImportError as Error};
use crate::file_hashes;
use crate::keys::ResumeKey;
use crate::metainfo::{self, Metainfo};
use crate::torrent::{
    ContentLayout, FilePriority, ImportedTorrent, Metadata, Ratio, ShareLimit, ShareLimitAction,
    ShareLimitsMode, SkipReason, SkippedKey, SkippedName, TorrentState, UnknownName,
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

/// What becomes of a key.
enum Role {
    /// It says what the torrent is, so it is refused with a value of another
    /// type.
    Identity,
    /// It fills a field, which goes without it when its value is of another
    /// type.
    Setting(Shape),
    Skipped(SkipReason),
}

/// A torrent's v1 and v2 info hashes, each there or not.
type InfoHashes = (Option<[u8; 20]>, Option<[u8; 32]>);

/// The type of a setting's value, that of a list's items included.
#[derive(Clone, Copy)]
enum Shape {
    Int,
    Text,
    IntOrText,
    Ints,
    Texts,
    /// A list of lists of text.
    Tiers,
    Dicts,
}

impl Shape {
    fn fits(self, value: Value<'_>) -> bool {
        let all =
            |fits: fn(Value<'_>) -> bool| value.list().is_some_and(|list| list.iter().all(fits));
        match self {
            Self::Int => value.int().is_some(),
            Self::Text => value.bytes().is_some(),
            Self::IntOrText => value.int().is_some() || value.bytes().is_some(),
            Self::Ints => all(|item| item.int().is_some()),
            Self::Texts => all(|item| item.bytes().is_some()),
            Self::Tiers => all(|item| Self::Texts.fits(item)),
            Self::Dicts => all(|item| item.dict().is_some()),
        }
    }
}

fn role(key: ResumeKey) -> Role {
    use ResumeKey as K;
    match key {
        K::FileFormat | K::FileVersion | K::Info | K::InfoHash | K::InfoHash2 | K::SavePath => {
            Role::Identity
        }
        K::ActiveTime
        | K::AddedTime
        | K::AutoManaged
        | K::CompletedTime
        | K::DownloadRateLimit
        | K::Paused
        | K::QbtFirstLastPiecePriority
        | K::QbtHasRootFolder
        | K::QbtInactiveSeedingTimeLimit
        | K::QbtSeedingTimeLimit
        | K::SeedMode
        | K::SeedingTime
        | K::SequentialDownload
        | K::SuperSeeding
        | K::TotalDownloaded
        | K::TotalUploaded
        | K::UploadRateLimit => Role::Setting(Shape::Int),
        K::QbtCategory
        | K::QbtContentLayout
        | K::QbtDownloadPath
        | K::QbtName
        | K::QbtSavePath
        | K::QbtShareLimitAction
        | K::QbtShareLimitsMode => Role::Setting(Shape::Text),
        K::QbtRatioLimit => Role::Setting(Shape::IntOrText),
        K::FilePriority => Role::Setting(Shape::Ints),
        K::MappedFiles | K::QbtTags | K::UrlList => Role::Setting(Shape::Texts),
        K::Trackers => Role::Setting(Shape::Tiers),
        K::Trees => Role::Setting(Shape::Dicts),
        // libtorrent src/read_resume_data.cpp:440-466
        K::Peers | K::Peers6 | K::BannedPeers | K::BannedPeers6 => {
            Role::Skipped(SkipReason::PeerList)
        }
        // libtorrent src/read_resume_data.cpp:381-435, :469-487. `pieces` is
        // read for `have_all` alone.
        K::Pieces | K::Verified | K::Unfinished | K::PiecePriority => {
            Role::Skipped(SkipReason::PieceState)
        }
        // libtorrent src/read_resume_data.cpp:246-257
        K::FinishedTime
        | K::LastSeenComplete
        | K::LastDownload
        | K::LastUpload
        | K::NumComplete
        | K::NumIncomplete
        | K::NumDownloaded => Role::Skipped(SkipReason::TransientStatistic),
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
        // bencoderesumedatastorage.cpp:305, :306, :348-355
        | K::QbtComment
        | K::QbtSeedStatus
        | K::QbtSslCertificate
        | K::QbtSslDhParams
        | K::QbtSslPrivateKey
        | K::QbtStopCondition => Role::Skipped(SkipReason::NoField),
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
                    let reason = match role(key) {
                        Role::Setting(shape) if !shape.fits(value) => Some(SkipReason::WrongType),
                        Role::Identity | Role::Setting(_) => None,
                        Role::Skipped(reason) => Some(reason),
                    };
                    if reason != Some(SkipReason::WrongType) {
                        values.insert(key, value);
                    }
                    skipped.extend(reason.map(|reason| SkippedKey {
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
            Some(Value::Int(_) | Value::Bytes(_) | Value::List(_)) => {
                Err(Error::WrongType(ResumeKey::Info.into()))
            }
        }
    }

    pub(crate) fn describe(self, metainfo: Option<Metainfo>) -> Result<ImportedTorrent, Error> {
        let format = self.bit_format()?;
        let (info_hash_v1, info_hash_v2) = self.info_hashes(metainfo.as_ref())?;
        let current_path = self.current_path()?;

        // An empty save path is automatic management, and then the download
        // path is not read (bencoderesumedatastorage.cpp:320-327).
        let save_path = self.text(ResumeKey::QbtSavePath)?;
        let auto_managed = save_path.is_none();
        let download_path = match auto_managed {
            true => None,
            false => self.text(ResumeKey::QbtDownloadPath)?,
        };
        let piece_count = metainfo.as_ref().map(|metainfo| metainfo.piece_count);
        let file_priorities = self.file_priorities()?;

        Ok(ImportedTorrent {
            info_hash_v1,
            info_hash_v2,
            metadata: match metainfo {
                Some(_) => Metadata::Present,
                None => Metadata::Missing,
            },
            private: metainfo.as_ref().map(|metainfo| metainfo.private),
            // bencoderesumedatastorage.cpp:304
            name: self.text(ResumeKey::QbtName)?,
            current_path,
            save_path,
            download_path,
            auto_managed,
            content_layout: self.content_layout()?,
            // bencoderesumedatastorage.cpp:303
            category: self.text(ResumeKey::QbtCategory)?,
            tags: self.tags()?,
            state: self.state(),
            // libtorrent src/read_resume_data.cpp:280
            sequential: self.flag(ResumeKey::SequentialDownload, false),
            // bencoderesumedatastorage.cpp:307
            first_last_piece_priority: self.flag(ResumeKey::QbtFirstLastPiecePriority, false),
            // libtorrent src/read_resume_data.cpp:275
            super_seeding: self.flag(ResumeKey::SuperSeeding, false),
            ratio_limit: self.ratio_limit()?,
            // bencoderesumedatastorage.cpp:314
            seeding_time_limit: self.minutes(ResumeKey::QbtSeedingTimeLimit),
            // bencoderesumedatastorage.cpp:315
            inactive_seeding_time_limit: self.minutes(ResumeKey::QbtInactiveSeedingTimeLimit),
            // bencoderesumedatastorage.cpp:317
            share_limit_action: self
                .text(ResumeKey::QbtShareLimitAction)?
                .map_or(ShareLimitAction::UseGlobal, |name| {
                    ShareLimitAction::from_stored(&name)
                }),
            // bencoderesumedatastorage.cpp:316
            share_limits_mode: self
                .text(ResumeKey::QbtShareLimitsMode)?
                .map_or(ShareLimitsMode::UseGlobal, |name| {
                    ShareLimitsMode::from_stored(&name)
                }),
            // libtorrent src/read_resume_data.cpp:262-263
            upload_limit: self.speed_limit(ResumeKey::UploadRateLimit),
            download_limit: self.speed_limit(ResumeKey::DownloadRateLimit),
            // libtorrent src/read_resume_data.cpp:242-247
            total_uploaded: self.count(ResumeKey::TotalUploaded),
            total_downloaded: self.count(ResumeKey::TotalDownloaded),
            active_time: self.count(ResumeKey::ActiveTime),
            seeding_time: self.count(ResumeKey::SeedingTime),
            // libtorrent src/read_resume_data.cpp:307-308
            added_time: self.time(ResumeKey::AddedTime),
            completed_time: self.time(ResumeKey::CompletedTime),
            have_all: self.have_all(format, piece_count, &file_priorities),
            piece_count,
            file_priorities,
            renamed_files: self.renamed_files()?,
            file_hashes: metainfo.map_or_else(Vec::new, |metainfo| {
                file_hashes::read(
                    &metainfo.v2_files,
                    metainfo.piece_length,
                    self.items(ResumeKey::Trees),
                    format,
                )
            }),
            trackers: self.trackers()?,
            url_seeds: self.url_seeds()?,
            skipped: self.skipped,
        })
    }

    // libtorrent src/read_resume_data.cpp:84-97
    fn bit_format(&self) -> Result<BitFormat, Error> {
        match self.identity_bytes(ResumeKey::FileFormat)? {
            Some(b"libtorrent resume file") => {}
            Some(_) => return Err(Error::InvalidValue(ResumeKey::FileFormat.into())),
            None => return Err(Error::MissingKey(ResumeKey::FileFormat.into())),
        }
        match self.values.get(&ResumeKey::FileVersion) {
            None | Some(Value::Int(1)) => Ok(BitFormat::OnePerByte),
            Some(Value::Int(2)) => Ok(BitFormat::Packed),
            Some(Value::Int(_)) => Err(Error::InvalidValue(ResumeKey::FileVersion.into())),
            Some(Value::Bytes(_) | Value::List(_) | Value::Dict(_)) => {
                Err(Error::WrongType(ResumeKey::FileVersion.into()))
            }
        }
    }

    // libtorrent src/read_resume_data.cpp:99-113; the check of the pair is at
    // bencoderesumedatastorage.cpp:406. A hash the resume data does not have
    // is written as zeros.
    fn info_hashes(&self, metainfo: Option<&Metainfo>) -> Result<InfoHashes, Error> {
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
        match self.identity_bytes(key)? {
            None => Ok(None),
            Some(bytes) => <[u8; N]>::try_from(bytes)
                .map(|hash| Some(hash).filter(|hash| hash.iter().any(|&byte| byte != 0)))
                .map_err(|_| Error::InvalidValue(key.into())),
        }
    }

    // bencoderesumedatastorage.cpp:416-419, torrentimpl.cpp:617
    fn current_path(&self) -> Result<String, Error> {
        let key = ResumeKey::SavePath;
        match self.identity_bytes(key)? {
            None | Some(b"") => Err(Error::MissingKey(key.into())),
            Some(path) => utf8(path, key).map(str::to_owned),
        }
    }

    // bencoderesumedatastorage.cpp:331-341: an older torrent has
    // `qBt-hasRootFolder` instead of the layout.
    fn content_layout(&self) -> Result<ContentLayout, Error> {
        let key = ResumeKey::QbtContentLayout;
        if let Some(name) = self.bytes(key) {
            return utf8(name, key).map(ContentLayout::from_stored);
        }
        Ok(match self.flag(ResumeKey::QbtHasRootFolder, false) {
            true => ContentLayout::Original,
            false => ContentLayout::NoSubfolder,
        })
    }

    // bencoderesumedatastorage.cpp:421-423. Both flags are set when absent
    // (libtorrent torrent_flags.hpp:309, src/read_resume_data.cpp:37).
    fn state(&self) -> TorrentState {
        let paused = self.flag(ResumeKey::Paused, true);
        let queued = self.flag(ResumeKey::AutoManaged, true);
        match (paused, queued) {
            (true, false) => TorrentState::Stopped,
            (true | false, true) => TorrentState::Running,
            (false, false) => TorrentState::ForcedRunning,
        }
    }

    // bencoderesumedatastorage.cpp:309-313: thousandths, or in an older file
    // the ratio itself as text.
    fn ratio_limit(&self) -> Result<ShareLimit<Ratio>, Error> {
        let key = ResumeKey::QbtRatioLimit;
        let thousandths = match (self.int(key), self.bytes(key)) {
            (Some(thousandths), _) => thousandths,
            (None, None | Some(b"")) => return Ok(ShareLimit::UseGlobal),
            (None, Some(text)) => {
                let ratio = std::str::from_utf8(text)
                    .ok()
                    .and_then(|text| text.parse::<f64>().ok())
                    .filter(|ratio| ratio.is_finite())
                    .ok_or(Error::InvalidValue(key.into()))?;
                (ratio * 1000.0).round() as i64
            }
        };
        Ok(ShareLimit::from_stored_ratio(thousandths))
    }

    fn minutes(&self, key: ResumeKey) -> ShareLimit<u64> {
        self.int(key)
            .map_or(ShareLimit::UseGlobal, ShareLimit::from_stored_minutes)
    }

    // `cleanLimitValue` (torrentimpl.cpp:299): negative and the largest int
    // are no limit, and so is the 0 it turns them into.
    fn speed_limit(&self, key: ResumeKey) -> Option<u64> {
        const NO_LIMIT: u64 = i32::MAX as u64;
        self.int(key)
            .and_then(|limit| u64::try_from(limit).ok())
            .filter(|&limit| limit != 0 && limit != NO_LIMIT)
    }

    // libtorrent src/read_resume_data.cpp:381-415. With no piece state, seed
    // mode is the claim, unless a file is not wanted (src/torrent.cpp:411).
    fn have_all(
        &self,
        format: BitFormat,
        piece_count: Option<u32>,
        priorities: &[FilePriority],
    ) -> bool {
        let Some(count) = piece_count.and_then(|count| usize::try_from(count).ok()) else {
            return false;
        };
        match self.bytes(ResumeKey::Pieces) {
            Some(bytes) => Bits { bytes, format }.all(0..count),
            None => {
                self.flag(ResumeKey::SeedMode, false)
                    && !priorities.contains(&FilePriority::DoNotDownload)
            }
        }
    }

    // libtorrent src/read_resume_data.cpp:312-331
    fn file_priorities(&self) -> Result<Vec<FilePriority>, Error> {
        let mut priorities = Vec::new();
        for priority in self.items(ResumeKey::FilePriority).filter_map(Value::int) {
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
        for name in self.items(key).filter_map(Value::bytes) {
            let name = Some(utf8(name, key)?).filter(|name| !name.is_empty());
            push(&mut names, name.map(str::to_owned), MAX_FILES, Bound::Files)?;
        }
        Ok(names)
    }

    // bencoderesumedatastorage.cpp:357-365; an empty tag is not one
    // (src/base/tag.cpp:55).
    fn tags(&self) -> Result<Vec<String>, Error> {
        let key = ResumeKey::QbtTags;
        let mut tags = Vec::new();
        for tag in self.items(key).filter_map(Value::bytes) {
            if !tag.is_empty() {
                let tag = utf8(tag, key)?.to_owned();
                push(&mut tags, tag, MAX_TAGS, Bound::Tags)?;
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
        for saved in self.items(key).filter_map(Value::list) {
            let mut tier = Vec::new();
            for url in saved.iter().filter_map(Value::bytes) {
                if url.is_empty() {
                    continue;
                }
                if tiers.len() == MAX_TRACKER_TIERS {
                    return Err(Error::TooMany(Bound::TrackerTiers));
                }
                if count == MAX_TRACKERS {
                    return Err(Error::TooMany(Bound::Trackers));
                }
                count += 1;
                tier.push(TrackerUrl::new(utf8(url, key)?));
            }
            if !tier.is_empty() {
                tiers.push(tier);
            }
        }
        Ok(tiers)
    }

    // libtorrent src/read_resume_data.cpp:366-378
    fn url_seeds(&self) -> Result<Vec<TrackerUrl>, Error> {
        let key = ResumeKey::UrlList;
        let mut seeds = Vec::new();
        for url in self.items(key).filter_map(Value::bytes) {
            if !url.is_empty() {
                let url = TrackerUrl::new(utf8(url, key)?);
                push(&mut seeds, url, MAX_URL_SEEDS, Bound::UrlSeeds)?;
            }
        }
        Ok(seeds)
    }

    fn identity_bytes(&self, key: ResumeKey) -> Result<Option<&'a [u8]>, Error> {
        match self.values.get(&key) {
            None => Ok(None),
            Some(Value::Bytes(bytes)) => Ok(Some(bytes)),
            Some(Value::Int(_) | Value::List(_) | Value::Dict(_)) => {
                Err(Error::WrongType(key.into()))
            }
        }
    }

    // A setting of the wrong type is not among the values, so None below is
    // an absent key.

    fn int(&self, key: ResumeKey) -> Option<i64> {
        self.values.get(&key).copied().and_then(Value::int)
    }

    fn bytes(&self, key: ResumeKey) -> Option<&'a [u8]> {
        self.values.get(&key).copied().and_then(Value::bytes)
    }

    fn items(&self, key: ResumeKey) -> impl Iterator<Item = Value<'a>> + use<'a> {
        let list = self.values.get(&key).copied().and_then(Value::list);
        list.into_iter().flat_map(|list| list.iter())
    }

    fn flag(&self, key: ResumeKey, absent: bool) -> bool {
        self.int(key).map_or(absent, |flag| flag != 0)
    }

    /// A total. One below zero counts as none.
    fn count(&self, key: ResumeKey) -> u64 {
        self.int(key)
            .and_then(|count| u64::try_from(count).ok())
            .unwrap_or(0)
    }

    /// A time, which is written as 0 for never.
    fn time(&self, key: ResumeKey) -> Option<i64> {
        self.int(key).filter(|&time| time > 0)
    }

    /// A text. An empty one is one that was not set.
    fn text(&self, key: ResumeKey) -> Result<Option<String>, Error> {
        self.bytes(key)
            .filter(|text| !text.is_empty())
            .map(|text| utf8(text, key).map(str::to_owned))
            .transpose()
    }
}

fn utf8(bytes: &[u8], key: ResumeKey) -> Result<&str, Error> {
    std::str::from_utf8(bytes).map_err(|_| Error::NotUtf8(key.into()))
}

fn push<T>(list: &mut Vec<T>, item: T, limit: usize, bound: Bound) -> Result<(), Error> {
    if list.len() == limit {
        return Err(Error::TooMany(bound));
    }
    list.push(item);
    Ok(())
}
