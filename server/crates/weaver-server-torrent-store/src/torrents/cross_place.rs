// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A cross-seed's files, put where its torrent reads them as second entries
// of the files another torrent has: each a clone where the disk makes one,
// else a hard link, and never a copy. All of a placement is of one kind,
// decided on its first file. One that fails part way takes away the entries
// and folders it made, and nothing else.
//
// Everything here waits on a disk, so it runs off the async runtime.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use weaver_model::files::sanitize_path_component;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::matcher::Pair;
use weaver_server_disk::operations::disk::beneath::{self, Access, BeneathError};
use weaver_server_disk::runtime::fs::{Linked, clone_exclusive, hard_link_exclusive};
use weaver_server_jobs::jobs::working_dir::{make_under_shared_dirs, remove_emptied_output_dir};

use super::files::Files;
use super::layout::PieceLayout;
use super::model::{LinkKind, TrackerEntry};
use super::writes::Place;

// The folder every cross-seed goes in, under the folder its source's
// category completes into.
const CROSS_SEED_DIR: &str = "cross-seed";
// The folder of those whose torrent names no tracker.
const NO_TRACKER_DIR: &str = "no-tracker";

// How a second entry of a file is asked for. Both make it under a free name
// and never copy (`weaver_server_disk::runtime::fs`).
pub trait Links: Send + Sync {
    fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked>;
    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked>;
}

// As the mount makes them.
pub struct OnMount;

impl Links for OnMount {
    fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked> {
        clone_exclusive(source, to)
    }

    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
        hard_link_exclusive(source, to)
    }
}

// Why nothing was placed. A file is the candidate's, by its index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the folder it would go in is there already")]
    DestinationExists,
    #[error("the folder it would go in could not be made: {0}")]
    Folder(io::ErrorKind),
    #[error("the disk can link no file from where the files are to where they would go")]
    NoLink,
    #[error(
        "file {linked}, which would be linked, shares a piece with file {missing}, which is not here"
    )]
    SharedPiece { linked: u32, missing: u32 },
    #[error("the torrent matched keeps its files closed")]
    SourceClosed,
    #[error("the file matched to file {file} is not there")]
    SourceMissing { file: u32 },
    #[error("the file matched to file {file} leads outside its torrent's folder")]
    SourceOutside { file: u32 },
    #[error("what is matched to file {file} is no longer a file of its length")]
    SourceChanged { file: u32 },
    #[error("file {file} has no path of its own inside the folder")]
    Path { file: u32 },
    #[error("file {file} could not be placed: {cause}")]
    File { file: u32, cause: io::ErrorKind },
}

// The folder a torrent of `trackers` is placed in under `cross-seed`: the
// host of the first, and no other part of it, since a tracker's path or
// query may hold the account's key.
pub fn tracker_dir(trackers: &[TrackerEntry]) -> String {
    trackers
        .first()
        .and_then(|tracker| weaver_torrent::tracker_url(&tracker.url).ok())
        .and_then(|url| url.host_str().map(sanitize_path_component))
        .unwrap_or_else(|| NO_TRACKER_DIR.to_owned())
}

// A placement to make, for the torrent of `job_id`.
pub struct ToPlace {
    pub job_id: JobId,
    // The folder the source's category completes into.
    pub parent: PathBuf,
    // Of `tracker_dir`.
    pub tracker_dir: String,
    // The candidate's name, as its metainfo has it.
    pub name: String,
    pub layout: Arc<PieceLayout>,
    // Each candidate file with the source's it is.
    pub pairs: Vec<Pair>,
    // The candidate files the source has none of. They are not made here.
    pub missing: Vec<u32>,
    pub source: Arc<Files>,
}

// Files placed: what was made, to be taken away again if the torrent they
// are for is not added.
#[derive(Debug)]
#[must_use = "a placement no torrent has is undone"]
pub struct Placement {
    pub dir: PathBuf,
    pub link: LinkKind,
    made: Made,
}

impl Placement {
    // Takes away what was placed.
    pub fn undo(self) {
        self.made.undo();
    }
}

// The entries a placement made, in the order it made them.
#[derive(Debug)]
struct Made {
    job_id: JobId,
    dir: PathBuf,
    files: Vec<PathBuf>,
    folders: Vec<PathBuf>,
}

impl Made {
    fn undo(self) {
        let stays = |path: &Path, error: io::Error| {
            tracing::warn!(path = %path.display(), %error, "part of a cross-seed that was not added stays");
        };
        for file in &self.files {
            if let Err(error) = std::fs::remove_file(file) {
                stays(file, error);
            }
        }
        for folder in self.folders.iter().rev() {
            if let Err(error) = std::fs::remove_dir(folder) {
                stays(folder, error);
            }
        }
        if let Err(error) = remove_emptied_output_dir(&self.dir, self.job_id) {
            stays(&self.dir, error);
        }
    }

    // The folders of `file`, a path under `dir`, those not there made.
    fn folders_of(&mut self, file: &Path) -> io::Result<()> {
        let Some(parent) = file.parent() else {
            return Ok(());
        };
        let mut missing = Vec::new();
        for folder in parent.ancestors().take_while(|folder| *folder != self.dir) {
            match std::fs::symlink_metadata(folder) {
                Ok(found) if found.is_dir() => break,
                Ok(_) => return Err(io::ErrorKind::NotADirectory.into()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => missing.push(folder),
                Err(error) => return Err(error),
            }
        }
        for folder in missing.into_iter().rev() {
            std::fs::create_dir(folder)?;
            self.folders.push(folder.to_path_buf());
        }
        Ok(())
    }
}

impl ToPlace {
    // Every file placed by `links`, or none and why.
    pub fn run(self, links: &dyn Links) -> Result<Placement, Refusal> {
        if self.source.is_shut() {
            return Err(Refusal::SourceClosed);
        }
        let dir = make_under_shared_dirs(
            &self.parent,
            &[CROSS_SEED_DIR, &self.tracker_dir],
            &sanitize_path_component(self.name.trim()),
            self.job_id,
        )
        .map_err(|error| match error.kind() {
            io::ErrorKind::AlreadyExists => Refusal::DestinationExists,
            other => Refusal::Folder(other),
        })?;
        let mut made = Made {
            job_id: self.job_id,
            dir,
            files: Vec::new(),
            folders: Vec::new(),
        };
        match self.link_all(links, &mut made) {
            Ok(link) => Ok(Placement {
                dir: made.dir.clone(),
                link,
                made,
            }),
            Err(refused) => {
                made.undo();
                Err(refused)
            }
        }
    }

    fn link_all(&self, links: &dyn Links, made: &mut Made) -> Result<LinkKind, Refusal> {
        // The paths the torrent's own store reads: a name that would leave
        // the folder is refused here as it is there.
        let there = Files::new(&self.layout, &Default::default(), made.dir.clone())
            .map_err(|error| Refusal::Folder(error.kind()))?;
        let there = there.placed();
        // Held over the whole placement, so no move takes the source's files
        // from under it.
        let held = self.source.placed();
        let mut kind = None;
        for pair in &self.pairs {
            let file = pair.candidate;
            let to = there
                .path(file as usize)
                .ok()
                .filter(|to| to.starts_with(&made.dir) && *to != made.dir)
                .ok_or(Refusal::Path { file })?;
            let length = self
                .layout
                .file(file as usize)
                .ok_or(Refusal::Path { file })?
                .length;
            let failed = |error: io::Error| Refusal::File {
                file,
                cause: error.kind(),
            };
            made.folders_of(&to).map_err(failed)?;
            if length == 0 {
                // It has no bytes to share, and its source may never have
                // been written.
                File::create_new(&to).map_err(failed)?;
                made.files.push(to);
                continue;
            }
            let source = held
                .place(pair.searchee as usize)
                .map_err(|_| Refusal::SourceMissing { file })?;
            let tried = match &kind {
                Some(kind) => std::slice::from_ref(kind),
                None => &[LinkKind::Cloned, LinkKind::HardLinked][..],
            };
            let mut linked = None;
            for tried in tried {
                if kind.is_none() && *tried == LinkKind::HardLinked {
                    self.no_shared_piece()?;
                }
                if source_linked(links, *tried, &source, &to, file, length)? {
                    linked = Some(*tried);
                    break;
                }
            }
            kind = Some(linked.ok_or(Refusal::NoLink)?);
            made.files.push(to.clone());
            // The entry is of the file looked at, not of one put in its
            // place meanwhile.
            let entry = std::fs::symlink_metadata(&to).map_err(failed)?;
            if !entry.is_file() || entry.len() != length {
                return Err(Refusal::SourceChanged { file });
            }
        }
        kind.ok_or(Refusal::NoLink)
    }

    // No piece has bytes of a file that would be a hard link and of one not
    // here: fetching the piece would write to the first, which is the
    // source's own.
    fn no_shared_piece(&self) -> Result<(), Refusal> {
        if self.missing.is_empty() {
            return Ok(());
        }
        let mut absent = vec![false; self.layout.file_count()];
        for file in &self.missing {
            if let Some(absent) = absent.get_mut(*file as usize) {
                *absent = true;
            }
        }
        // The last file of each kind with bytes, and the last piece it is
        // in.
        let (mut linked, mut missing) = (None, None);
        for (index, file) in self.layout.files().enumerate() {
            let pieces = self.layout.file_pieces(index);
            if file.padding || pieces.is_empty() {
                continue;
            }
            let here = (index as u32, pieces.end - 1);
            let (own, other) = if absent[index] {
                (&mut missing, &linked)
            } else {
                (&mut linked, &missing)
            };
            if let Some((other, last)) = *other
                && last >= pieces.start
            {
                let (linked, missing) = if absent[index] {
                    (other, here.0)
                } else {
                    (here.0, other)
                };
                return Err(Refusal::SharedPiece { linked, missing });
            }
            *own = Some(here);
        }
        Ok(())
    }
}

// Whether the file `source` has a second entry of
// `kind` at `to` now; false where the disk makes none of that kind.
fn source_linked(
    links: &dyn Links,
    kind: LinkKind,
    source: &Place,
    to: &Path,
    file: u32,
    length: u64,
) -> Result<bool, Refusal> {
    let Place { path, within } = source;
    let source_failed = |error: io::Error| match error.kind() {
        io::ErrorKind::NotFound => Refusal::SourceMissing { file },
        cause => Refusal::File { file, cause },
    };
    let name = path
        .strip_prefix(within)
        .map_err(|_| Refusal::SourceOutside { file })?;
    let opened = beneath::open(within, name, Access::Read).map_err(|error| match error {
        BeneathError::Outside { .. } => Refusal::SourceOutside { file },
        BeneathError::Io(error) => source_failed(error),
    })?;
    let found = opened.metadata().map_err(source_failed)?;
    if !found.is_file() || found.len() != length {
        return Err(Refusal::SourceChanged { file });
    }
    let linked = match kind {
        LinkKind::Cloned => links.clone_file(&opened, to),
        // What a move leaves, never how a file is placed.
        LinkKind::Copied => return Ok(false),
        LinkKind::HardLinked => {
            // By its real path: a link by name would be a second name of a
            // symbolic link, not of the file it leads to.
            let real = path.canonicalize().map_err(source_failed)?;
            let within = within.canonicalize().map_err(source_failed)?;
            if !real.starts_with(within) {
                return Err(Refusal::SourceOutside { file });
            }
            links.hard_link(&real, to)
        }
    };
    match linked {
        Ok(Linked::Made) => Ok(true),
        Ok(Linked::Unsupported) => Ok(false),
        Err(error) => Err(Refusal::File {
            file,
            cause: error.kind(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::super::layout::PieceFile;
    use super::*;

    // Mounts as a test has them: which links there are, and the file whose
    // link fails.
    struct Mount {
        clones: bool,
        hard_links: bool,
        fails_at: Option<&'static str>,
    }

    impl Mount {
        fn answer(
            &self,
            there: bool,
            to: &Path,
            make: impl FnOnce() -> io::Result<Linked>,
        ) -> io::Result<Linked> {
            if !there {
                return Ok(Linked::Unsupported);
            }
            if self.fails_at.is_some_and(|name| to.ends_with(name)) {
                return Err(io::ErrorKind::StorageFull.into());
            }
            make()
        }
    }

    impl Links for Mount {
        fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked> {
            self.answer(self.clones, to, || clone_exclusive(source, to))
        }

        fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
            self.answer(self.hard_links, to, || hard_link_exclusive(source, to))
        }
    }

    const LINKS_ONLY: Mount = Mount {
        clones: false,
        hard_links: true,
        fails_at: None,
    };

    fn layout(files: &[(&str, u64, bool)]) -> Arc<PieceLayout> {
        let files = files
            .iter()
            .map(|(name, length, padding)| PieceFile {
                name: (*name).to_owned(),
                length: *length,
                padding: *padding,
            })
            .collect();
        Arc::new(PieceLayout::new(1024, files).unwrap())
    }

    // A source of two files, one renamed on disk, and a candidate that has
    // them in folders of its own, with padding between and an empty file.
    struct Rig {
        temp: tempfile::TempDir,
        source: Arc<Files>,
        held: PathBuf,
        parent: PathBuf,
    }

    impl Rig {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let held = temp.path().join("held");
            std::fs::create_dir(&held).unwrap();
            std::fs::write(held.join("now.bin"), [1; 1500]).unwrap();
            std::fs::write(held.join("b.bin"), [2; 700]).unwrap();
            let layout = layout(&[("a.bin", 1500, false), ("b.bin", 700, false)]);
            let renamed = super::super::model::Renamed::from([(0, "now.bin".to_owned())]);
            let source = Arc::new(Files::new(&layout, &renamed, held.clone()).unwrap());
            let parent = temp.path().join("complete/tv");
            Self {
                temp,
                source,
                held,
                parent,
            }
        }

        fn place(&self, links: &dyn Links) -> Result<Placement, Refusal> {
            self.place_with(links, &[], &[])
        }

        // The same with `more` after its files, those `missing` names not
        // here.
        fn place_with(
            &self,
            links: &dyn Links,
            more: &[(&str, u64, bool)],
            missing: &[u32],
        ) -> Result<Placement, Refusal> {
            let pair = |candidate, searchee| Pair {
                candidate,
                searchee,
                tie: None,
            };
            ToPlace {
                job_id: JobId(7),
                parent: self.parent.clone(),
                tracker_dir: "tracker.example".to_owned(),
                name: " A/Set ".to_owned(),
                layout: layout(
                    &[
                        &[
                            ("x/y/b.bin", 700, false),
                            (".pad/324", 324, true),
                            ("x/a.bin", 1500, false),
                            ("x/none", 0, false),
                        ],
                        more,
                    ]
                    .concat(),
                ),
                pairs: vec![pair(0, 1), pair(2, 0), pair(3, 9)],
                missing: missing.to_vec(),
                source: Arc::clone(&self.source),
            }
            .run(links)
        }

        // Nothing of the placement is left, down to the folders it shares.
        fn assert_untouched(&self) {
            assert!(!self.parent.join(CROSS_SEED_DIR).exists());
            assert_eq!(std::fs::read(self.held.join("now.bin")).unwrap(), [1; 1500]);
            assert_eq!(std::fs::read(self.held.join("b.bin")).unwrap(), [2; 700]);
        }
    }

    fn assert_placed(dir: &Path) {
        assert_eq!(std::fs::read(dir.join("x/a.bin")).unwrap(), [1; 1500]);
        assert_eq!(std::fs::read(dir.join("x/y/b.bin")).unwrap(), [2; 700]);
        assert_eq!(std::fs::read(dir.join("x/none")).unwrap(), [0; 0]);
        assert!(!dir.join(".pad").exists());
    }

    #[test]
    fn files_are_linked_at_the_candidates_own_paths_by_what_the_disk_makes() {
        let rig = Rig::new();
        let placed = rig.place(&OnMount).unwrap();
        assert_eq!(
            placed.dir,
            rig.parent.join("cross-seed/tracker.example/A_Set")
        );
        assert_placed(&placed.dir);
        // What the disk makes says what a write to one does to the other.
        std::fs::write(placed.dir.join("x/a.bin"), [9; 1500]).unwrap();
        let source = std::fs::read(rig.held.join("now.bin")).unwrap();
        match placed.link {
            LinkKind::Cloned => assert_eq!(source, [1; 1500]),
            LinkKind::HardLinked => assert_eq!(source, [9; 1500]),
            LinkKind::Copied => panic!("a placement never copies"),
        }
    }

    #[test]
    fn files_are_hard_linked_where_no_clone_is_made() {
        let rig = Rig::new();
        let placed = rig.place(&LINKS_ONLY).unwrap();
        assert_eq!(placed.link, LinkKind::HardLinked);
        assert_placed(&placed.dir);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let inode = |path: PathBuf| std::fs::metadata(path).unwrap().ino();
            assert_eq!(
                inode(placed.dir.join("x/a.bin")),
                inode(rig.held.join("now.bin"))
            );
        }
        placed.undo();
        rig.assert_untouched();
    }

    #[test]
    fn a_disk_that_makes_no_link_is_a_refusal_and_never_a_copy() {
        let rig = Rig::new();
        let none = Mount {
            clones: false,
            hard_links: false,
            fails_at: None,
        };
        assert_eq!(rig.place(&none).unwrap_err(), Refusal::NoLink);
        rig.assert_untouched();
    }

    // `a.bin` ends 476 bytes into the third piece.
    #[test]
    fn a_missing_file_that_starts_a_piece_is_placed_beside_hard_links() {
        let rig = Rig::new();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let placed = rig.place_with(&LINKS_ONLY, &more, &[5]).unwrap();
        assert_eq!(placed.link, LinkKind::HardLinked);
        assert_placed(&placed.dir);
        assert!(!placed.dir.join("x/c.bin").exists());
        placed.undo();
        rig.assert_untouched();
    }

    #[test]
    fn a_piece_of_a_held_and_a_missing_file_refuses_hard_links_alone() {
        let rig = Rig::new();
        let more = [("x/c.bin", 900, false), ("x/d.bin", 10, false)];
        assert_eq!(
            rig.place_with(&LINKS_ONLY, &more, &[4, 5]).unwrap_err(),
            Refusal::SharedPiece {
                linked: 2,
                missing: 4
            }
        );
        rig.assert_untouched();
        // Clones are written like any file. This disk is only asked for one.
        struct Cloning;
        impl Links for Cloning {
            fn clone_file(&self, mut source: &File, to: &Path) -> io::Result<Linked> {
                io::copy(&mut source, &mut File::create_new(to)?)?;
                Ok(Linked::Made)
            }

            fn hard_link(&self, _: &Path, _: &Path) -> io::Result<Linked> {
                unreachable!("a clone was made")
            }
        }
        let placed = rig.place_with(&Cloning, &more, &[4, 5]).unwrap();
        assert_eq!(placed.link, LinkKind::Cloned);
        assert_placed(&placed.dir);
        placed.undo();
        rig.assert_untouched();
    }

    #[test]
    fn a_failure_part_way_leaves_no_file_or_folder() {
        let rig = Rig::new();
        let failing = Mount {
            fails_at: Some("a.bin"),
            ..LINKS_ONLY
        };
        assert_eq!(
            rig.place(&failing).unwrap_err(),
            Refusal::File {
                file: 2,
                cause: io::ErrorKind::StorageFull
            }
        );
        rig.assert_untouched();
    }

    #[test]
    fn a_folder_there_already_is_refused_and_stays() {
        let rig = Rig::new();
        let taken = rig.parent.join("cross-seed/tracker.example/A_Set");
        std::fs::create_dir_all(&taken).unwrap();
        std::fs::write(taken.join("mine"), b"mine").unwrap();
        assert_eq!(rig.place(&OnMount).unwrap_err(), Refusal::DestinationExists);
        assert_eq!(std::fs::read(taken.join("mine")).unwrap(), b"mine");
        assert_eq!(std::fs::read_dir(&taken).unwrap().count(), 1);
    }

    #[test]
    fn a_source_file_gone_or_of_another_length_is_refused() {
        let rig = Rig::new();
        std::fs::write(rig.held.join("now.bin"), [1; 1499]).unwrap();
        assert_eq!(
            rig.place(&OnMount).unwrap_err(),
            Refusal::SourceChanged { file: 2 }
        );
        std::fs::remove_file(rig.held.join("now.bin")).unwrap();
        assert_eq!(
            rig.place(&OnMount).unwrap_err(),
            Refusal::SourceMissing { file: 2 }
        );
        assert!(!rig.parent.join(CROSS_SEED_DIR).exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_source_file_that_leads_outside_its_folder_is_refused() {
        let rig = Rig::new();
        let outside = rig.temp.path().join("outside");
        std::fs::write(&outside, [1; 1500]).unwrap();
        std::fs::remove_file(rig.held.join("now.bin")).unwrap();
        std::os::unix::fs::symlink(&outside, rig.held.join("now.bin")).unwrap();
        assert_eq!(
            rig.place(&LINKS_ONLY).unwrap_err(),
            Refusal::SourceOutside { file: 2 }
        );
        assert!(!rig.parent.join(CROSS_SEED_DIR).exists());
    }

    #[test]
    fn a_trackers_folder_is_its_host_alone() {
        let named =
            |url: &str| tracker_dir(&[super::super::metainfo::tracker(0, url.as_bytes()).unwrap()]);
        assert_eq!(
            named("https://user:word@Tracker.Example:8443/0123456789abcdef/announce?passkey=k"),
            "tracker.example"
        );
        assert_eq!(named("udp://[2001:db8::1]:80/k/announce"), "[2001_db8__1]");
        assert_eq!(tracker_dir(&[]), "no-tracker");
    }
}
