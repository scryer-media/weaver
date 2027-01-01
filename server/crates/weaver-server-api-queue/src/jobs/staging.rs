// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use weaver_server_db::persistence::store_fault::StoreTask;

use graphql_turbo::UploadValue;
use weaver_nzb::Nzb;

use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_api_shared::uploads::normalize_uploaded_nzb_reader;
use weaver_server_core::auth::generate_api_key;
use weaver_server_core::ingest::{
    PreparedPersistedNzb, StagedSubmissionPreparation, SubmitNzbError, nzb_to_submission_spec,
    parse_and_hash_persisted_nzb_bytes, persist_decoded_nzb_reader_to_zstd,
};
use weaver_server_core::jobs::FingerprintEvidence;

const DEFAULT_STAGED_UPLOAD_TTL: Duration = Duration::from_secs(15 * 60);
const DEFAULT_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) struct StagedUploadEntry {
    pub(crate) id: String,
    pub(crate) owner: CallerIdentity,
    pub(crate) filename: String,
    pub(crate) nzb_zstd: Vec<u8>,
    pub(crate) preparation: Option<StagedSubmissionPreparation>,
    pub(crate) scan_before_parse: bool,
    created_at: Instant,
    last_touched_at: Instant,
}

fn staged_preparation_from_nzb(
    nzb: &Nzb,
    filename: &str,
    job_hash: [u8; 32],
) -> StagedSubmissionPreparation {
    let spec = nzb_to_submission_spec(nzb, Some(filename), None, None, Vec::new());
    let evidence = FingerprintEvidence::from_validated_spec(&spec, job_hash);
    StagedSubmissionPreparation { spec, evidence }
}

impl StagedUploadEntry {
    pub(crate) async fn rehydrate_preparation(&mut self) -> Result<(), SubmitNzbError> {
        if self.scan_before_parse {
            return Ok(());
        }
        let filename = self.filename.clone();
        let nzb_zstd = self.nzb_zstd.clone();
        let preparation = tokio::task::spawn_blocking(move || {
            let (nzb, raw_job_hash) = match parse_and_hash_persisted_nzb_bytes(&nzb_zstd) {
                Ok(parsed) => parsed,
                Err(weaver_server_core::ingest::PersistedNzbError::Io(error)) => {
                    return Err(SubmitNzbError::Save(error));
                }
                Err(weaver_server_core::ingest::PersistedNzbError::Parse(error)) => {
                    return Err(SubmitNzbError::Parse(error));
                }
            };
            if nzb.files.is_empty() {
                return Err(SubmitNzbError::Empty);
            }
            Ok(staged_preparation_from_nzb(&nzb, &filename, raw_job_hash))
        })
        .await
        .map_err(|error| {
            SubmitNzbError::State(weaver_server_core::StateError::task_ended(
                StoreTask::SubmissionPreparation,
                error,
            ))
        })??;
        self.preparation = Some(preparation);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StagedUploadSummary {
    pub(crate) staged_upload_id: String,
    pub(crate) filename: String,
    pub(crate) display_name: String,
    pub(crate) total_files: Option<u32>,
    pub(crate) total_bytes: Option<u64>,
}

#[derive(Clone)]
pub struct StagedUploadManager {
    inner: Arc<RwLock<HashMap<String, StagedUploadEntry>>>,
    ttl: Duration,
    cleanup_interval: Duration,
}

impl Default for StagedUploadManager {
    fn default() -> Self {
        Self::new()
    }
}

impl StagedUploadManager {
    pub fn new() -> Self {
        Self::with_timing(DEFAULT_STAGED_UPLOAD_TTL, DEFAULT_CLEANUP_INTERVAL)
    }

    pub(crate) fn with_timing(ttl: Duration, cleanup_interval: Duration) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            ttl,
            cleanup_interval,
        }
    }

    pub fn spawn_cleanup_worker(&self) {
        let this = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(this.cleanup_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let _ = this.purge_expired();
            }
        });
    }

    pub(crate) async fn stage_upload(
        &self,
        owner: CallerIdentity,
        upload: UploadValue,
        filename_override: Option<String>,
        scan_before_parse: bool,
    ) -> Result<StagedUploadSummary, SubmitNzbError> {
        let filename = filename_override
            .filter(|value| !value.trim().is_empty())
            .or_else(|| (!upload.filename.trim().is_empty()).then_some(upload.filename.clone()))
            .unwrap_or_else(|| "upload.nzb".to_string());
        let source = normalize_uploaded_nzb_reader(upload)?;
        if scan_before_parse {
            // Selection depends on the category and parameters chosen at submit
            // time. Keep the bounded decoded input intact until that scan runs.
            let nzb_zstd = tokio::task::spawn_blocking(move || {
                zstd::stream::encode_all(source, 3).map_err(SubmitNzbError::Save)
            })
            .await
            .map_err(|error| SubmitNzbError::Upload(std::io::Error::other(error)))??;
            let staged_upload_id = generate_api_key();
            let now = Instant::now();
            self.restore_entry(StagedUploadEntry {
                id: staged_upload_id.clone(),
                owner,
                filename: filename.clone(),
                nzb_zstd,
                preparation: None,
                scan_before_parse,
                created_at: now,
                last_touched_at: now,
            });
            return Ok(StagedUploadSummary {
                staged_upload_id,
                display_name: filename.clone(),
                filename,
                total_files: None,
                total_bytes: None,
            });
        }
        let persist_result = tokio::task::spawn_blocking(move || {
            let mut source = source;
            persist_decoded_nzb_reader_to_zstd(&mut source)
        })
        .await
        .map_err(|error| SubmitNzbError::Upload(std::io::Error::other(error.to_string())))?;
        let prepared = match persist_result {
            Ok(values) => values,
            Err(weaver_server_core::ingest::PersistedNzbError::Io(error)) => {
                return Err(SubmitNzbError::Save(error));
            }
            Err(weaver_server_core::ingest::PersistedNzbError::Parse(error)) => {
                return Err(SubmitNzbError::Parse(error));
            }
        };
        if prepared.nzb.files.is_empty() {
            return Err(SubmitNzbError::Empty);
        }

        let PreparedPersistedNzb {
            nzb_zstd,
            nzb,
            raw_job_hash,
        } = prepared;
        let filename_for_preparation = filename.clone();
        let preparation = tokio::task::spawn_blocking(move || {
            staged_preparation_from_nzb(&nzb, &filename_for_preparation, raw_job_hash)
        })
        .await
        .map_err(|error| {
            SubmitNzbError::State(weaver_server_core::StateError::task_ended(
                StoreTask::SubmissionPreparation,
                error,
            ))
        })?;
        let display_name = preparation.spec.name.clone();
        let total_files = preparation.spec.files.len() as u32;
        let total_bytes = preparation.spec.total_bytes;
        let staged_upload_id = generate_api_key();
        let now = Instant::now();
        let entry = StagedUploadEntry {
            id: staged_upload_id.clone(),
            owner,
            filename: filename.clone(),
            nzb_zstd,
            preparation: Some(preparation),
            scan_before_parse,
            created_at: now,
            last_touched_at: now,
        };

        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::purge_expired_locked(&mut guard, self.ttl);
        guard.insert(staged_upload_id.clone(), entry);

        Ok(StagedUploadSummary {
            staged_upload_id,
            filename,
            display_name,
            total_files: Some(total_files),
            total_bytes: Some(total_bytes),
        })
    }

    pub(crate) fn discard_owned(&self, owner: &CallerIdentity, ids: &[String]) -> usize {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::purge_expired_locked(&mut guard, self.ttl);
        let mut removed = 0usize;
        for id in ids {
            let should_remove = guard
                .get(id)
                .map(|entry| &entry.owner == owner)
                .unwrap_or(false);
            if should_remove && guard.remove(id).is_some() {
                removed += 1;
            }
        }
        removed
    }

    pub(crate) fn take_for_submit(
        &self,
        owner: &CallerIdentity,
        ids: &[String],
    ) -> (Vec<StagedUploadEntry>, Vec<String>) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::purge_expired_locked(&mut guard, self.ttl);

        let mut found = Vec::with_capacity(ids.len());
        let mut missing = Vec::new();

        for id in ids {
            let Some(entry) = guard.get(id) else {
                missing.push(id.clone());
                continue;
            };
            if &entry.owner != owner {
                missing.push(id.clone());
                continue;
            }
            if let Some(mut taken) = guard.remove(id) {
                taken.last_touched_at = Instant::now();
                found.push(taken);
            } else {
                missing.push(id.clone());
            }
        }

        (found, missing)
    }

    pub(crate) fn restore_entry(&self, entry: StagedUploadEntry) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(entry.id.clone(), entry);
    }

    pub(crate) fn purge_expired(&self) -> usize {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::purge_expired_locked(&mut guard, self.ttl)
    }

    fn purge_expired_locked(
        guard: &mut HashMap<String, StagedUploadEntry>,
        ttl: Duration,
    ) -> usize {
        let before = guard.len();
        guard.retain(|_, entry| {
            entry.created_at.elapsed() < ttl && entry.last_touched_at.elapsed() < ttl
        });
        before.saturating_sub(guard.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;
    use std::io::Write;

    use lzma_turbo::{LzmaEncProps, XzWriter};

    fn minimal_nzb(name: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="test@test.com" date="1234567890" subject="{name} - &quot;file.rar&quot; yEnc (1/1)">
    <groups><group>alt.binaries.test</group></groups>
    <segments><segment bytes="500000" number="1">{name}-seg1@test.com</segment></segments>
  </file>
</nzb>"#
        )
    }

    fn make_upload(name: &str) -> UploadValue {
        UploadValue {
            filename: format!("{name}.nzb"),
            content_type: Some("application/x-nzb".to_string()),
            content: minimal_nzb(name).into_bytes().into(),
        }
    }

    fn make_large_single_file_upload(segment_count: usize) -> UploadValue {
        let mut xml = String::with_capacity(segment_count * 65);
        xml.push_str(r#"<nzb><file poster="p" date="0" subject="large"><segments>"#);
        for number in 1..=segment_count {
            write!(
                xml,
                r#"<segment bytes="1" number="{number}">{number}@test</segment>"#
            )
            .unwrap();
        }
        xml.push_str("</segments></file></nzb>");
        UploadValue {
            filename: "large.nzb".to_string(),
            content_type: Some("application/x-nzb".to_string()),
            content: xml.into_bytes().into(),
        }
    }

    fn make_xz_upload(filename: &str, content_type: &str, name: &str) -> UploadValue {
        let props = LzmaEncProps::xz_preset(0, false).unwrap();
        let mut writer = XzWriter::new(Vec::new(), &props).unwrap();
        writer.write_all(minimal_nzb(name).as_bytes()).unwrap();
        UploadValue {
            filename: filename.to_string(),
            content_type: Some(content_type.to_string()),
            content: writer.finish().unwrap().into(),
        }
    }

    #[tokio::test]
    async fn take_for_submit_is_scoped_to_owner() {
        let manager =
            StagedUploadManager::with_timing(Duration::from_secs(60), Duration::from_secs(60));
        let owner_a = CallerIdentity::Local([1; 32]);
        let owner_b = CallerIdentity::Local([2; 32]);
        let staged = manager
            .stage_upload(owner_a.clone(), make_upload("owned"), None, false)
            .await
            .unwrap();

        let (found, missing) =
            manager.take_for_submit(&owner_b, std::slice::from_ref(&staged.staged_upload_id));
        assert!(found.is_empty());
        assert_eq!(missing, vec![staged.staged_upload_id]);
    }

    #[tokio::test]
    async fn stages_xz_uploads_by_filename_or_mime_type() {
        let manager =
            StagedUploadManager::with_timing(Duration::from_secs(60), Duration::from_secs(60));
        let owner = CallerIdentity::Local([4; 32]);

        for (filename, content_type) in [
            ("filename.nzb.xz", "application/octet-stream"),
            ("mime.nzb", "application/x-xz"),
        ] {
            let staged = manager
                .stage_upload(
                    owner.clone(),
                    make_xz_upload(filename, content_type, "xz-upload"),
                    None,
                    false,
                )
                .await
                .unwrap();
            assert_eq!(staged.filename, filename);
            assert_eq!(staged.total_files, Some(1));
        }
    }

    #[tokio::test]
    async fn stages_a_file_above_the_former_per_file_segment_cap() {
        const SEGMENTS: usize = 100_001;
        let manager =
            StagedUploadManager::with_timing(Duration::from_secs(60), Duration::from_secs(60));
        let owner = CallerIdentity::Local([5; 32]);

        let staged = manager
            .stage_upload(owner, make_large_single_file_upload(SEGMENTS), None, false)
            .await
            .unwrap();

        assert_eq!(staged.total_files, Some(1));
        assert_eq!(staged.total_bytes, Some(SEGMENTS as u64));
        let entries = manager
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let preparation = entries[&staged.staged_upload_id]
            .preparation
            .as_ref()
            .unwrap();
        assert_eq!(preparation.spec.files[0].segments.len(), SEGMENTS);
    }

    #[tokio::test]
    async fn purge_expired_removes_stale_entries() {
        let manager = StagedUploadManager::with_timing(Duration::ZERO, Duration::from_secs(60));
        let owner = CallerIdentity::Local([3; 32]);
        let staged = manager
            .stage_upload(owner.clone(), make_upload("expired"), None, false)
            .await
            .unwrap();

        assert_eq!(manager.purge_expired(), 1);
        let (found, missing) =
            manager.take_for_submit(&owner, std::slice::from_ref(&staged.staged_upload_id));
        assert!(found.is_empty());
        assert_eq!(missing, vec![staged.staged_upload_id]);
    }

    #[tokio::test]
    async fn scan_staging_keeps_unparsed_input_and_retry_does_not_parse_it() {
        let manager = StagedUploadManager::new();
        let owner = CallerIdentity::Local([6; 32]);
        let source = b"incomplete NZB for a scan script to repair";
        let upload = || UploadValue {
            filename: "repairable.nzb".into(),
            content_type: None,
            content: source.to_vec().into(),
        };
        assert!(
            manager
                .stage_upload(owner.clone(), upload(), None, false)
                .await
                .is_err()
        );
        let staged = manager
            .stage_upload(owner.clone(), upload(), None, true)
            .await
            .unwrap();
        assert_eq!(staged.total_files, None);
        assert_eq!(staged.total_bytes, None);
        let (mut found, missing) = manager.take_for_submit(&owner, &[staged.staged_upload_id]);
        assert!(missing.is_empty());
        let mut entry = found.pop().unwrap();
        assert!(entry.preparation.is_none());
        assert_eq!(
            zstd::stream::decode_all(entry.nzb_zstd.as_slice()).unwrap(),
            source
        );
        entry.rehydrate_preparation().await.unwrap();
        assert!(entry.preparation.is_none());
        let id = entry.id.clone();
        manager.restore_entry(entry);
        let (found, missing) = manager.take_for_submit(&owner, &[id]);
        assert!(missing.is_empty());
        assert!(found[0].scan_before_parse);
    }
}
