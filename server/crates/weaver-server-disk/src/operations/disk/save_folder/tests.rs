// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::os::unix::fs::symlink;

// `save`, a link to `first`, and `second`, each with an `a.bin` of its own.
struct Places {
    _top: tempfile::TempDir,
    save: PathBuf,
    first: PathBuf,
    second: PathBuf,
}

fn places() -> Places {
    let top = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(top.path()).unwrap();
    let [save, first, second] = ["save", "first", "second"].map(|name| root.join(name));
    for dir in [&first, &second] {
        std::fs::create_dir(dir).unwrap();
        std::fs::write(
            dir.join("a.bin"),
            dir.file_name().unwrap().as_encoded_bytes(),
        )
        .unwrap();
    }
    symlink(&first, &save).unwrap();
    Places {
        _top: top,
        save,
        first,
        second,
    }
}

impl Places {
    fn exchange(&self) {
        std::fs::remove_file(&self.save).unwrap();
        symlink(&self.second, &self.save).unwrap();
    }
}

type Told = Arc<Mutex<Vec<Found>>>;

fn followed(dir: &Path, recorded: Option<&Path>) -> (SaveFolder, Told) {
    let told = Told::default();
    let tell = Arc::clone(&told);
    let folder = SaveFolder::followed(
        Location::local(dir),
        recorded.map(Location::local),
        Arc::new(move |found| tell.lock().unwrap().push(found)),
    );
    (folder, told)
}

fn told(told: &Told) -> Vec<Found> {
    std::mem::take(&mut *told.lock().unwrap())
}

fn open(folder: &SaveFolder, name: &str, access: Access) -> Result<DiskFile, BeneathError> {
    folder.open_file(Path::new(name), access)
}

fn refused(opened: Result<DiskFile, BeneathError>) {
    assert!(FolderChanged::is_beneath(&opened.err().unwrap()));
}

// A link in the folder's path is followed, and where it led is told once.
#[test]
fn the_first_open_records_where_the_folder_leads() {
    let places = places();
    let (folder, heard) = followed(&places.save, None);
    open(&folder, "a.bin", Access::Read).unwrap();
    open(&folder, "a.bin", Access::Read).unwrap();
    let first = Location::local(&places.first);
    assert_eq!(told(&heard), [Found::Leads(first.clone())]);
    assert_eq!(folder.recorded(), Some(first));
    assert!(!folder.changed());
}

// An open on the folder already seen asks which folder it is, once, and
// resolves nothing; the first of a run resolves its path once.
#[test]
fn an_open_asks_once_which_folder_it_is() {
    let places = places();
    let (folder, _) = followed(&places.save, Some(&places.first));
    open(&folder, "a.bin", Access::Read).unwrap();
    let [identities, resolves] = folder.looks();
    assert_eq!([identities, resolves], [1, 1]);
    for opens in 1..=3 {
        open(&folder, "a.bin", Access::Read).unwrap();
        assert_eq!(folder.looks(), [identities + opens, resolves]);
    }
}

#[test]
fn nothing_opens_through_a_link_exchanged_for_another() {
    let places = places();
    let (folder, heard) = followed(&places.save, Some(&places.first));
    open(&folder, "a.bin", Access::Read).unwrap();
    places.exchange();
    refused(open(&folder, "a.bin", Access::Read));
    refused(open(&folder, "b.bin", Access::Write));
    refused(open(&folder, "sub/b.bin", Access::Write));
    assert!(folder.changed());
    assert_eq!(folder.check(), Err(FolderChanged));
    assert_eq!(told(&heard), [Found::Changed]);
    for dir in [&places.first, &places.second] {
        assert_eq!(std::fs::read_dir(dir).unwrap().count(), 1);
    }
}

// The exchange is found with no folder seen in this run, as at a start.
#[test]
fn a_link_exchanged_while_nothing_ran_is_found_by_the_first_look() {
    let places = places();
    places.exchange();
    let (folder, heard) = followed(&places.save, Some(&places.first));
    assert_eq!(folder.check(), Err(FolderChanged));
    assert_eq!(told(&heard), [Found::Changed]);
}

// Put back, it stays as it was found until it is recorded anew.
#[test]
fn a_folder_found_changed_stays_so_until_it_is_recorded_anew() {
    let places = places();
    places.exchange();
    let (folder, heard) = followed(&places.save, Some(&places.first));
    assert_eq!(folder.check(), Err(FolderChanged));
    std::fs::remove_file(&places.save).unwrap();
    symlink(&places.first, &places.save).unwrap();
    assert_eq!(folder.check(), Err(FolderChanged));

    std::fs::remove_file(&places.save).unwrap();
    symlink(&places.second, &places.save).unwrap();
    let second = Location::local(&places.second);
    folder.record_anew();
    assert_eq!(folder.recorded(), Some(second.clone()));
    assert_eq!(folder.recorded(), Some(second));
    assert!(!folder.changed());
    open(&folder, "a.bin", Access::Read).unwrap();
    assert_eq!(told(&heard), [Found::Changed]);
}

// Another folder at the same resolved path, as of a drive mounted again.
#[test]
fn another_folder_at_the_same_place_is_no_exchange() {
    let places = places();
    let (folder, heard) = followed(&places.save, Some(&places.first));
    open(&folder, "a.bin", Access::Read).unwrap();
    std::fs::rename(&places.first, places.first.with_file_name("old")).unwrap();
    std::fs::create_dir(&places.first).unwrap();
    std::fs::write(places.first.join("a.bin"), b"again").unwrap();
    open(&folder, "a.bin", Access::Read).unwrap();
    assert!(!folder.changed());
    assert_eq!(told(&heard), []);
}

// A folder that is not there is no exchange: a read says it is not there, and
// a write makes it where it was.
#[test]
fn a_folder_that_is_gone_is_made_again_where_it_was() {
    let places = places();
    let (folder, _) = followed(&places.first, Some(&places.first));
    open(&folder, "a.bin", Access::Read).unwrap();
    std::fs::remove_dir_all(&places.first).unwrap();
    let error = io::Error::from(open(&folder, "a.bin", Access::Read).err().unwrap());
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert_eq!(folder.check(), Ok(()));
    open(&folder, "b.bin", Access::Write).unwrap();
    assert!(places.first.join("b.bin").is_file());
    assert!(!folder.changed());
}

// A link to nothing is no exchange, and nothing is made through it.
#[test]
fn a_link_to_nothing_is_no_exchange() {
    let places = places();
    let (folder, _) = followed(&places.save, Some(&places.first));
    std::fs::remove_dir_all(&places.first).unwrap();
    assert_eq!(folder.check(), Ok(()));
    assert!(open(&folder, "b.bin", Access::Write).is_err());
    assert!(!folder.changed());
}

// A folder not there, above which a link was exchanged, is made in neither
// place.
#[test]
fn a_missing_folder_is_not_made_through_an_exchanged_link() {
    let places = places();
    let [dir, recorded] = [&places.save, &places.first].map(|at| at.join("job"));
    places.exchange();
    let (folder, heard) = followed(&dir, Some(&recorded));
    refused(open(&folder, "b.bin", Access::Write));
    assert_eq!(told(&heard), [Found::Changed]);
    assert!(!recorded.exists());
    assert!(!places.second.join("job").exists());
    // A look with nothing to open finds it too.
    let (folder, _) = followed(&dir, Some(&recorded));
    assert_eq!(folder.check(), Err(FolderChanged));
}

// Files Weaver moved are followed where they went. Those of a folder that led
// elsewhere are not known to be there, so it still does.
#[test]
fn a_move_records_the_new_folder_and_keeps_an_exchange() {
    let places = places();
    let (folder, heard) = followed(&places.save, Some(&places.first));
    open(&folder, "a.bin", Access::Read).unwrap();
    let moved = folder.moved_to(Location::local(&places.second));
    assert_eq!(moved.recorded(), Some(Location::local(&places.second)));
    open(&moved, "a.bin", Access::Read).unwrap();
    assert_eq!(told(&heard), []);

    places.exchange();
    assert_eq!(folder.check(), Err(FolderChanged));
    let moved = folder.moved_to(Location::local(&places.second));
    assert!(moved.changed());
    refused(open(&moved, "a.bin", Access::Read));
    assert_eq!(moved.recorded(), Some(Location::local(&places.first)));
}
