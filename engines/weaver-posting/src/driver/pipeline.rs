// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Pipeline workers. Each runs on a thread of its own and owns its files: it
// opens them, reads them, hashes each whole file in order as it reads it,
// and ships each part to the encoder, a file's last part with the whole
// file's CRC32. A part the ledger sends back is read again here, before any
// fresh part. Once every fresh part is shipped the worker waits until each
// part of its files is delivered, or the job stops.
//
// A worker reaches the run through its `Feed`. In direct mode the payload
// worker reads the job's own files; a recovery worker makes its set in
// staging once the payload's input files are complete (`Gate::PayloadInputs`),
// then opens and ships the set.
//
// The 7z payload worker (`crate::sevenz`) uses the same feed out of order:
// it claims a part of the archive before its turn and ships its bytes as it
// writes them, then reads the whole archive in order for its hashes, ships
// what it did not, and the archive's first and last articles last. A part
// sent back is read again from staging, as any other.

use std::cell::RefCell;
use std::fs::File;
use std::path::{Path, PathBuf};

use weaver_nntp::post_article::{PostHeaders, write_headers};
use weaver_yenc::crc::Crc32;
use weaver_yenc::crc32_combine;

use super::encoder::{ArticleInput, Encoder, ShipError, encode};
use super::ledger::{Claim, Ledger, Post, Task, check_regular, next_task};
use super::{PostJob, PostJobError, PostProgress, WholeFileHashes};
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::geometry::{FileParts, GeometryError};
use crate::identity::FileRef;
use crate::resume::RecoveryFile;
use crate::walk::{OpenWalkedError, open_walked};

// A signal one pipeline worker gives the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate {
    // The payload's input files are complete: a recovery set can be made
    // over them. In direct mode given at once.
    PayloadInputs,
    // The PAR2 set is made: the PAR3 set is made after it, so the two never
    // hold their creation memory at once.
    Par2Made,
}

impl Gate {
    fn bit(self) -> u32 {
        match self {
            Self::PayloadInputs => 1,
            Self::Par2Made => 2,
        }
    }
}

// One pipeline worker's handle on the run.
pub(crate) struct Feed<'r, 'b, C> {
    job: &'r PostJob,
    clock: &'r C,
    progress: &'r PostProgress,
    ledger: &'r Ledger<'b>,
    encoder: &'r Encoder<'r, 'b>,
    owner: u32,
    cancel: &'r PostCancel,
    // Where each of its opened files is read from.
    paths: RefCell<Vec<(u32, PathBuf)>>,
    // The yEnc name of the file last shipped out of order.
    name: RefCell<Option<(u32, String)>>,
    // Buffers for an article measured out of order.
    measure: RefCell<(Vec<u8>, Vec<u8>)>,
}

// One file's hashes as it is read in order.
struct Running {
    file: u32,
    crc32: Option<u32>,
    blake3: blake3::Hasher,
}

// A worker's buffers, allocated once and used for every part.
struct Reader {
    // One part's raw bytes.
    input: Vec<u8>,
    // An article measured without being shipped.
    measure: Vec<u8>,
    head: Vec<u8>,
    // The file last read, kept open for its next part.
    open: Option<(u32, File)>,
    // The yEnc name of the file last named.
    name: Option<(u32, String)>,
}

impl<'r, 'b, C: Clock> Feed<'r, 'b, C> {
    pub(super) fn new(
        job: &'r PostJob,
        clock: &'r C,
        progress: &'r PostProgress,
        ledger: &'r Ledger<'b>,
        encoder: &'r Encoder<'r, 'b>,
        owner: u32,
        cancel: &'r PostCancel,
    ) -> Self {
        Self {
            job,
            clock,
            progress,
            ledger,
            encoder,
            owner,
            cancel,
            paths: RefCell::new(Vec::new()),
            name: RefCell::new(None),
            measure: RefCell::new((Vec::new(), Vec::new())),
        }
    }

    // The job is stopping, or has ended.
    pub(crate) fn halted(&self) -> bool {
        self.ledger.shared.halted()
    }

    pub(crate) fn now(&self) -> std::time::Duration {
        self.clock.now()
    }

    // Part `part` of file `index`, which the worker would ship before its
    // turn in order: see `Claim`. With `wait`, a part at its owner's mark
    // waits for a save to move the mark. None when the job is stopping.
    pub(crate) fn claim(&self, index: u32, part: u32, wait: bool) -> Option<Claim> {
        let shared = &self.ledger.shared;
        let mut state = shared.lock();
        loop {
            if state.finished() || shared.halted() {
                return None;
            }
            let now = self.clock.now();
            let due = state.save_due(now);
            let claim = state.claim(self.owner, index, part);
            // A part held at the mark can make a save due: the save thread
            // hears of it.
            if !due && state.save_due(now) {
                shared.woken.notify_all();
            }
            match claim {
                Claim::NotYet if wait => state = self.clock.wait(&shared.woken, state, None),
                claim => return Some(claim),
            }
        }
    }

    // Ship `raw`, part `post.part` of an opened file, out of order, waiting
    // for room in the buffer, or with `wait` off only if there is room now.
    // Returns whether it was shipped.
    pub(crate) fn ship_part(
        &self,
        post: Post,
        parts: &FileParts,
        raw: &[u8],
        file_crc32: Option<u32>,
        wait: bool,
    ) -> Result<bool, Option<PostJobError>> {
        let mut named = self.name.borrow_mut();
        if named.as_ref().is_none_or(|(at, _)| *at != post.file) {
            let reference = self.reference(post.file, parts);
            *named = Some((
                post.file,
                self.job.identity.article(&reference, 0, 0).yenc_name,
            ));
        }
        let name = &named.as_ref().expect("named above").1;
        let input = ArticleInput {
            post,
            name,
            parts,
            raw,
            file_crc32,
        };
        let shipped = if wait {
            self.encoder.ship(input)
        } else {
            self.encoder.try_ship(input)
        };
        match shipped {
            Ok(_) => Ok(true),
            Err(ShipError::NoRoom) => Ok(false),
            Err(ShipError::Halted) => Err(None),
            Err(ShipError::OverBudget(over)) => Err(Some(PostJobError::Buffer(over))),
            Err(ShipError::Article(source)) => Err(Some(self.article_error(post, source))),
        }
    }

    // Measure the article `raw` makes as part `post.part`, not shipped: its
    // size goes into the NZB.
    pub(crate) fn measure_part(
        &self,
        post: Post,
        parts: &FileParts,
        raw: &[u8],
    ) -> Result<(), Option<PostJobError>> {
        let mut buffers = self.measure.borrow_mut();
        let (head, measure) = &mut *buffers;
        let (bytes, _) = self.measure_raw(head, measure, raw, post, parts)?;
        self.ledger.shared.lock().measured(&post, bytes);
        Ok(())
    }

    // File `index` is read whole, out of order, and hashes as `hashes`: none
    // of its parts is read in order again.
    pub(crate) fn read_done(&self, index: u32, hashes: WholeFileHashes) {
        self.ledger
            .shared
            .lock()
            .read_out_of_order(self.job, self.owner, index, hashes);
        self.ledger.shared.woken.notify_all();
    }

    // How far the 7z archive is written, for the next checkpoint; none once
    // it is whole.
    pub(crate) fn archive_saved(&self, archive: Option<crate::archive::ArchiveCheckpoint>) {
        let mut state = self.ledger.shared.lock();
        if state.archive != archive {
            state.archive = archive;
            state.save.dirty = true;
            drop(state);
            self.ledger.shared.woken.notify_all();
        }
    }

    // Cancelled when the job stops, is cancelled or ends: for work the
    // worker does before it ships, such as making a recovery set.
    pub(crate) fn cancel(&self) -> &PostCancel {
        self.cancel
    }

    // Open file `index`, the worker's next file, read from `path` at
    // `size`. False when the job is stopping.
    pub(crate) fn open(&self, index: u32, path: &Path, size: u64) -> Result<bool, PostJobError> {
        self.open_cut(
            index,
            path,
            size,
            FileParts::new(size, self.job.article_bytes),
        )
    }

    // As `open`, for a PAR2 file the job made, whose recovery packets start
    // at `recovery_starts`: each starts an article.
    pub(crate) fn open_par2(
        &self,
        index: u32,
        path: &Path,
        size: u64,
        recovery_starts: &[u64],
    ) -> Result<bool, PostJobError> {
        self.open_cut(
            index,
            path,
            size,
            FileParts::par2_aligned(size, self.job.article_bytes, recovery_starts),
        )
    }

    fn open_cut(
        &self,
        index: u32,
        path: &Path,
        size: u64,
        parts: Result<FileParts, GeometryError>,
    ) -> Result<bool, PostJobError> {
        if self.ledger.shared.halted() {
            return Ok(false);
        }
        let name = &self.job.files[index as usize].name;
        check_regular(name, path, size)?;
        let parts = parts.map_err(|source| PostJobError::Geometry {
            name: name.clone(),
            source,
        })?;
        self.ledger.open(self.job, self.progress, index, parts)?;
        self.paths.borrow_mut().push((index, path.to_path_buf()));
        Ok(true)
    }

    // Files the worker made in staging, each whole: they are in the next
    // checkpoint, before any of their parts is shipped. A file listed
    // already, from the checkpoint the run resumed from, is listed again as
    // it is now.
    pub(crate) fn staged(&self, files: Vec<RecoveryFile>) {
        let mut state = self.ledger.shared.lock();
        let mut changed = false;
        for file in files {
            match state
                .staging
                .iter_mut()
                .find(|listed| listed.name == file.name)
            {
                Some(listed) if *listed == file => {}
                Some(listed) => {
                    *listed = file;
                    changed = true;
                }
                None => {
                    state.staging.push(file);
                    changed = true;
                }
            }
        }
        if changed {
            state.save.dirty = true;
        }
    }

    // The worker's input is written up to part `through`, counted over its
    // opened parts; `u64::MAX` once it is all on disk. Parts past it are not
    // read.
    pub(crate) fn written(&self, through: u64) {
        self.ledger.written(self.owner, through);
    }

    pub(crate) fn raise(&self, gate: Gate) {
        self.ledger.shared.lock().gates |= gate.bit();
        self.ledger.shared.woken.notify_all();
    }

    // Wait for `gate`. False when the job stopped first.
    pub(crate) fn wait(&self, gate: Gate) -> bool {
        let shared = &self.ledger.shared;
        let mut state = shared.lock();
        loop {
            if state.finished() || shared.halted() {
                return false;
            }
            if state.gates & gate.bit() != 0 {
                return true;
            }
            state = self.clock.wait(&shared.woken, state, None);
        }
    }

    // Ship the worker's opened files, and every part the ledger sends back,
    // until each part is delivered or the job stops. A read that fails, or
    // a part that cannot make an article, stops the job.
    pub(crate) fn post(&self) {
        let mut reader = Reader {
            input: Vec::with_capacity(usize::try_from(self.job.largest_part()).unwrap_or(0)),
            measure: Vec::new(),
            head: Vec::new(),
            open: None,
            name: None,
        };
        let mut running: Option<Running> = None;
        loop {
            let task = next_task(&self.ledger.shared, self.clock, self.owner);
            let result = match task {
                Task::Done => return,
                Task::Resend {
                    post,
                    parts,
                    file_crc32,
                } => self.resend(&mut reader, post, &parts, file_crc32),
                Task::Fresh { post, parts, ship } => {
                    self.fresh(&mut reader, &mut running, post, &parts, ship)
                }
            };
            match result {
                Ok(()) => {}
                Err(None) => return,
                Err(Some(error)) => {
                    self.ledger.shared.lock().stop_with(error);
                    self.ledger.shared.woken.notify_all();
                    return;
                }
            }
        }
    }

    fn resend(
        &self,
        reader: &mut Reader,
        post: Post,
        parts: &FileParts,
        file_crc32: Option<u32>,
    ) -> Result<(), Option<PostJobError>> {
        self.read(reader, post, parts)?;
        // The bytes read again are the bytes first sent, or the file
        // changed under the job.
        if let Some(first) = post.read_crc32 {
            let mut crc = Crc32::new();
            crc.update(&reader.input);
            if crc.finalize() != first {
                return Err(Some(PostJobError::PartChanged {
                    name: self.job.files[post.file as usize].name.clone(),
                    part: post.part + 1,
                }));
            }
        }
        self.ship(reader, post, parts, file_crc32).map(|_| ())
    }

    fn fresh(
        &self,
        reader: &mut Reader,
        running: &mut Option<Running>,
        post: Post,
        parts: &FileParts,
        ship: bool,
    ) -> Result<(), Option<PostJobError>> {
        self.read(reader, post, parts)?;
        let file = running.get_or_insert_with(|| Running {
            file: post.file,
            crc32: None,
            blake3: blake3::Hasher::new(),
        });
        debug_assert_eq!(file.file, post.file);
        let len = reader.input.len() as u64;
        let count = parts.count();
        let last = post.part + 1 == count;
        let pcrc32 = if ship {
            let file_crc32 = (last && count > 1).then(|| {
                let mut crc = Crc32::new();
                crc.update(&reader.input);
                fold(file.crc32, crc.finalize(), len)
            });
            self.ship(reader, post, parts, file_crc32)?
        } else {
            let (bytes, pcrc32) = self.measure(reader, post, parts)?;
            self.ledger.shared.lock().measured(&post, bytes);
            pcrc32
        };
        file.crc32 = Some(fold(file.crc32, pcrc32, len));
        file.blake3.update(&reader.input);
        if last {
            let file = running.take().expect("taken above");
            let hashes = WholeFileHashes {
                crc32: file.crc32.unwrap_or(0),
                blake3: *file.blake3.finalize().as_bytes(),
            };
            self.ledger
                .shared
                .lock()
                .hashed(self.job, post.file, hashes);
            self.ledger.shared.woken.notify_all();
        }
        Ok(())
    }

    // Read `post`'s part into `reader.input`.
    fn read(
        &self,
        reader: &mut Reader,
        post: Post,
        parts: &FileParts,
    ) -> Result<(), Option<PostJobError>> {
        let name = &self.job.files[post.file as usize].name;
        if reader.open.as_ref().is_none_or(|(at, _)| *at != post.file) {
            let paths = self.paths.borrow();
            let path = paths
                .iter()
                .find(|(index, _)| *index == post.file)
                .map(|(_, path)| path)
                .expect("a worker reads only its opened files");
            let opened = open_walked(path, parts.file_size()).map_err(|error| match error {
                OpenWalkedError::SizeChanged { found } => PostJobError::SizeChanged {
                    name: name.clone(),
                    expected: parts.file_size(),
                    found,
                },
                OpenWalkedError::Io(source) => PostJobError::Open {
                    name: name.clone(),
                    source,
                },
            })?;
            reader.open = Some((post.file, opened));
        }
        let (_, file) = reader.open.as_ref().expect("opened above");
        let range = parts.range(post.part);
        #[cfg(test)]
        if let Some((_, path)) = self
            .paths
            .borrow()
            .iter()
            .find(|(index, _)| *index == post.file)
        {
            super::read_log::read(path, range.start);
        }
        reader.input.clear();
        reader.input.resize((range.end - range.start) as usize, 0);
        read_at(file, &mut reader.input, range.start).map_err(|source| {
            Some(PostJobError::Read {
                name: name.clone(),
                source,
            })
        })
    }

    // The file's yEnc name.
    fn name<'n>(&self, reader: &'n mut Reader, post: Post, parts: &FileParts) -> &'n str {
        if reader.name.as_ref().is_none_or(|(at, _)| *at != post.file) {
            let reference = self.reference(post.file, parts);
            let name = self.job.identity.article(&reference, 0, 0).yenc_name;
            reader.name = Some((post.file, name));
        }
        &reader.name.as_ref().expect("named above").1
    }

    fn reference(&self, file: u32, parts: &FileParts) -> FileRef<'r> {
        FileRef {
            index: file,
            total_files: u32::try_from(self.job.files.len()).unwrap_or(u32::MAX),
            real_name: &self.job.files[file as usize].name,
            parts: parts.count(),
            file_size: parts.file_size(),
        }
    }

    // Hand the part in `reader.input` to the encoder. Returns its CRC32.
    fn ship(
        &self,
        reader: &mut Reader,
        post: Post,
        parts: &FileParts,
        file_crc32: Option<u32>,
    ) -> Result<u32, Option<PostJobError>> {
        self.name(reader, post, parts);
        let name = &reader.name.as_ref().expect("named above").1;
        let input = ArticleInput {
            post,
            name,
            parts,
            raw: &reader.input,
            file_crc32,
        };
        self.encoder.ship(input).map_err(|error| match error {
            ShipError::Halted | ShipError::NoRoom => None,
            ShipError::OverBudget(over) => Some(PostJobError::Buffer(over)),
            ShipError::Article(source) => Some(self.article_error(post, source)),
        })
    }

    // The size of the article the part in `reader.input` makes under its
    // try, and its CRC32, without shipping it.
    fn measure(
        &self,
        reader: &mut Reader,
        post: Post,
        parts: &FileParts,
    ) -> Result<(u32, u32), Option<PostJobError>> {
        let mut measure = std::mem::take(&mut reader.measure);
        let measured = self.measure_raw(&mut reader.head, &mut measure, &reader.input, post, parts);
        reader.measure = measure;
        measured
    }

    fn measure_raw(
        &self,
        head: &mut Vec<u8>,
        measure: &mut Vec<u8>,
        raw: &[u8],
        post: Post,
        parts: &FileParts,
    ) -> Result<(u32, u32), Option<PostJobError>> {
        let reference = self.reference(post.file, parts);
        let identity = self
            .job
            .identity
            .article(&reference, post.part, post.attempt);
        let headers = PostHeaders {
            from: &identity.from,
            newsgroups: &self.job.groups,
            subject: &identity.subject,
            message_id: &identity.message_id,
            date_unix: self.job.date_unix,
        };
        head.clear();
        write_headers(&headers, head).map_err(|source| Some(self.article_error(post, source)))?;
        measure.clear();
        // A measured last part carries no file CRC32; its size is the same.
        let file_crc32 = (post.part + 1 == parts.count() && parts.count() > 1).then_some(0);
        let input = ArticleInput {
            post,
            name: &identity.yenc_name,
            parts,
            raw,
            file_crc32,
        };
        let encoded = encode(&input, self.job.line_length, measure);
        let bytes = super::segment_bytes(measure.len());
        let (_, pcrc32) = encoded.map_err(|source| Some(self.article_error(post, source)))?;
        Ok((u32::try_from(bytes).unwrap_or(u32::MAX), pcrc32))
    }

    fn article_error(
        &self,
        post: Post,
        source: weaver_nntp::post_article::PostArticleError,
    ) -> PostJobError {
        PostJobError::Article {
            name: self.job.files[post.file as usize].name.clone(),
            part: post.part + 1,
            source,
        }
    }
}

// The CRC32 of a file's bytes so far, then `len` more whose CRC32 is `next`.
fn fold(before: Option<u32>, next: u32, len: u64) -> u32 {
    match before {
        Some(before) => crc32_combine(before, next, len),
        None => next,
    }
}

// Fill `buf` from `file` at `offset`, without moving a shared position.
#[cfg(unix)]
pub(crate) fn read_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
pub(crate) fn read_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        match std::os::windows::fs::FileExt::seek_read(file, buf, offset) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => {
                buf = &mut buf[read..];
                offset += read as u64;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
