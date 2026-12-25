// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;

use smb_share::{Command, DialRefused, MemoryShare, ResumeRefusal, VerifyFailure};
use tokio::runtime::{Builder, Runtime as Threads};

use super::*;

// Shares held in memory, by key, each over a connection that is up.
#[derive(Default)]
struct Held(HashMap<ShareKey, Share>);

impl ShareSource for Held {
    fn share(&self, key: &ShareKey) -> std::result::Result<Share, ShareUnavailable> {
        self.0
            .get(key)
            .map(Share::clone_handle)
            .ok_or(ShareUnavailable::NotConfigured)
    }
}

struct Down;

impl ShareSource for Down {
    fn share(&self, _key: &ShareKey) -> std::result::Result<Share, ShareUnavailable> {
        Err(ShareUnavailable::Offline)
    }
}

// Two shares of one server, and what drives them. The tests call from their
// own thread, which is no worker of it.
struct Fixture {
    disk: Disk,
    media: MemoryShare,
    connection: Share,
    folder: Location,
    other: Location,
    threads: Threads,
}

const ROOM: u64 = 64 * 1024 * 1024;

fn threads() -> Threads {
    Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap()
}

fn fixture(room: u64) -> Fixture {
    let threads = threads();
    let key = |share| ShareKey::new("nas", None, share).unwrap();
    let (media, other) = (MemoryShare::new(room), MemoryShare::new(room));
    let connection = media.share();
    let source = Held(HashMap::from([
        (key("Media"), connection.clone_handle()),
        (key("Other"), other.share()),
    ]));
    Fixture {
        disk: Disk::with_shares(Arc::new(source), threads.handle().clone()),
        media,
        connection,
        folder: Location::share(key("Media"), SharePath::root()),
        other: Location::share(key("Other"), SharePath::root()),
        threads,
    }
}

fn path(text: &str) -> SharePath {
    SharePath::parse(text, NamePolicy::Refuse).unwrap()
}

fn cause<T>(answer: Result<T>) -> Cause {
    answer.err().expect("the call should be refused").cause()
}

// What every storage answers alike, on a share.

#[test]
fn a_write_without_room_is_told_as_no_space() {
    let held = fixture(4);
    both_tests::a_write_without_room_is_told_as_no_space(&held.disk, &held.folder);
}

#[test]
fn a_read_past_the_end_gives_what_is_there() {
    let held = fixture(ROOM);
    both_tests::a_read_past_the_end_gives_what_is_there(&held.disk, &held.folder);
}

#[test]
fn a_file_made_new_never_takes_one_that_is_there() {
    let held = fixture(ROOM);
    both_tests::a_file_made_new_never_takes_one_that_is_there(&held.disk, &held.folder);
}

#[test]
fn a_folder_goes_only_empty() {
    let held = fixture(ROOM);
    both_tests::a_folder_goes_only_empty(&held.disk, &held.folder);
    let shelf = held.folder.join("shelf");
    held.disk
        .remove_file_blocking(&shelf.join("a.bin"))
        .unwrap();
    held.disk.remove_dir_blocking(&shelf).unwrap();
    assert_eq!(
        cause(held.disk.remove_dir_blocking(&shelf)),
        Cause::NotFound
    );
}

#[test]
fn an_awaited_listing_gives_every_entry_once() {
    let held = fixture(ROOM);
    held.threads
        .block_on(both_tests::an_awaited_listing_gives_every_entry_once(
            &held.disk,
            held.folder.clone(),
        ));
}

#[test]
fn a_copy_replaces_and_a_sync_makes_nothing() {
    let held = fixture(ROOM);
    both_tests::a_copy_replaces_and_a_sync_makes_nothing(&held.disk, &held.folder);
}

#[test]
fn a_rename_replaces_only_when_asked() {
    let held = fixture(ROOM);
    both_tests::a_rename_replaces_only_when_asked(&held.disk, &held.folder);
}

#[test]
fn a_second_name_is_the_same_file() {
    let held = fixture(ROOM);
    both_tests::a_second_name_is_the_same_file(&held.disk, &held.folder);
}

// A share says no count: the server is asked for none.
#[test]
fn a_files_names_are_counted_where_the_storage_says() {
    let held = fixture(ROOM);
    both_tests::a_files_names_are_counted_where_the_storage_says(&held.disk, &held.folder, false);
}

#[test]
fn a_clone_is_its_own_file_or_none() {
    let held = fixture(ROOM);
    both_tests::a_clone_is_its_own_file_or_none(&held.disk, &held.folder);
}

#[test]
fn an_open_folder_changes_only_what_is_in_it() {
    let held = fixture(ROOM);
    both_tests::an_open_folder_changes_only_what_is_in_it(&held.disk, &held.folder);
}

#[test]
fn an_existing_file_is_added_to_and_never_made() {
    let held = fixture(ROOM);
    both_tests::an_existing_file_is_added_to_and_never_made(&held.disk, &held.folder);
}

#[test]
fn a_file_that_is_not_text_is_refused_as_text() {
    let held = fixture(ROOM);
    both_tests::a_file_that_is_not_text_is_refused_as_text(&held.disk, &held.folder);
}

#[test]
fn a_file_is_streamed_from_front_to_back() {
    let held = fixture(ROOM);
    held.threads
        .block_on(both_tests::a_file_is_streamed_from_front_to_back(
            &held.disk,
            held.folder.clone(),
        ));
}

#[test]
fn a_file_is_read_no_further_than_asked() {
    let held = fixture(ROOM);
    both_tests::a_file_is_read_no_further_than_asked(&held.disk, &held.folder);
}

#[test]
fn buffers_are_filled_in_turn_from_one_offset() {
    let held = fixture(ROOM);
    both_tests::buffers_are_filled_in_turn_from_one_offset(&held.disk, &held.folder);
}

#[test]
fn a_file_replaced_holds_only_what_it_was_given() {
    let held = fixture(ROOM);
    both_tests::a_file_replaced_holds_only_what_it_was_given(&held.disk, &held.folder);
}

#[test]
fn a_folder_goes_with_all_it_holds() {
    let held = fixture(ROOM);
    both_tests::a_folder_goes_with_all_it_holds(&held.disk, &held.folder);
}

#[test]
fn an_open_folder_goes_with_its_contents() {
    let held = fixture(ROOM);
    both_tests::an_open_folder_goes_with_its_contents(&held.disk, &held.folder);
}

#[test]
fn an_open_file_is_the_one_its_path_names() {
    let held = fixture(ROOM);
    both_tests::an_open_file_is_the_one_its_path_names(&held.disk, &held.folder);
}

#[test]
fn an_open_file_outlives_its_name() {
    let held = fixture(ROOM);
    both_tests::an_open_file_outlives_its_name(&held.disk, &held.folder);
}

#[test]
fn room_set_aside_never_cuts_a_file() {
    let held = fixture(ROOM);
    both_tests::room_set_aside_never_cuts_a_file(&held.disk, &held.folder);
}

#[test]
fn the_space_is_that_of_what_is_there() {
    let held = fixture(ROOM);
    both_tests::the_space_is_that_of_what_is_there(&held.disk, &held.folder);
}

#[test]
fn two_folders_side_by_side_are_on_one_volume() {
    let held = fixture(ROOM);
    both_tests::two_folders_side_by_side_are_on_one_volume(&held.disk, &held.folder);
}

#[test]
fn a_unique_file_takes_a_name_nothing_holds() {
    let held = fixture(ROOM);
    both_tests::a_unique_file_takes_a_name_nothing_holds(&held.disk, &held.folder);
}

#[test]
fn a_name_below_a_folder_is_told_apart_from_it() {
    both_tests::a_name_below_a_folder_is_told_apart_from_it(&fixture(ROOM).folder);
}

// One share is one volume, whatever is there; another is not, nor is any
// folder of this machine.
#[test]
fn a_share_is_one_volume_and_no_other() {
    let held = fixture(ROOM);
    let same = |one: &Location, other: &Location| held.disk.same_volume_blocking(one, other);
    assert!(same(&held.folder, &held.folder.join("not/there")).unwrap());
    assert!(!same(&held.folder, &held.other).unwrap());
    let local = Location::local("/");
    assert!(!same(&held.folder, &local).unwrap());
    assert!(!same(&local, &held.folder).unwrap());
    assert_eq!(held.folder.strip_prefix(&held.other), None);
    assert_eq!(held.folder.strip_prefix(&local), None);
}

#[test]
fn the_space_of_a_share_is_what_its_server_says() {
    let held = fixture(64);
    both_tests::put(&held.disk, &held.folder.join("a.bin"), b"full");
    let space = held.disk.space_blocking(&held.folder).unwrap();
    assert_eq!((space.free, space.total), (60, 64));
}

#[test]
fn the_stable_bytes_of_a_share_are_its_text() {
    let text = "/smb/nas/Media/shelf/a.bin";
    let at = Location::parse(text).unwrap();
    assert_eq!(*at.stable_bytes(), *text.as_bytes());
}

// Locations and their text.

#[test]
fn a_share_is_written_as_text_and_read_back() {
    for text in [
        "/smb/nas/Media",
        "/smb/nas/Media/shelf/a file.bin",
        "/smb/nas.lan:4450/Media/a.bin",
        "/smb/192.0.2.7/Media$/a.bin",
        "/smb/[2001:db8::1]:4450/Media/a.bin",
        "/smb/[2001:db8::1]/Media",
    ] {
        let at = Location::parse(text).unwrap();
        assert!(at.local_path().is_none(), "{text}");
        assert_eq!(at.to_string(), text);
        assert_eq!(Location::parse(&at.to_string()), Ok(at));
    }
    let key = ShareKey::new("nas.lan", Some(4450), "Media").unwrap();
    assert_eq!(
        (key.host(), key.port(), key.share()),
        ("nas.lan", Some(4450), "Media")
    );
    assert_eq!(
        Location::parse("/smb/nas.lan:4450/Media/a.bin"),
        Ok(Location::share(key, path("a.bin")))
    );
}

#[test]
fn a_text_that_names_no_share_says_why() {
    use LocationRefused::*;
    for (text, why) in [
        ("/smb/", HostMissing),
        ("/smb//Media", HostMissing),
        ("/smb/:445/Media", HostMissing),
        ("/smb/user@nas/Media", HostInvalid),
        ("/smb/../Media", HostInvalid),
        ("/smb/[nas]/Media", HostInvalid),
        ("/smb/[::1/Media", HostInvalid),
        ("/smb/[::1]445/Media", HostInvalid),
        ("/smb/nas:/Media", PortInvalid),
        ("/smb/nas:0/Media", PortInvalid),
        ("/smb/nas:+445/Media", PortInvalid),
        ("/smb/nas:65536/Media", PortInvalid),
        ("/smb/nas", ShareMissing),
        ("/smb/nas/", ShareMissing),
        (
            "/smb/nas/Me?dia",
            ShareInvalid(NameRefused::ForbiddenChar('?')),
        ),
        ("/smb/nas/Media/", NameInvalid(NameRefused::Empty)),
        ("/smb/nas/Media/a//b", NameInvalid(NameRefused::Empty)),
        ("/smb/nas/Media/../b", NameInvalid(NameRefused::DotDot)),
        (
            "/smb/nas/Media/a\\b",
            NameInvalid(NameRefused::ForbiddenChar('\\')),
        ),
        (
            "/smb/nas/Media/NUL",
            NameInvalid(NameRefused::ReservedDeviceName),
        ),
    ] {
        assert_eq!(Location::parse(text), Err(why), "{text}");
    }
}

// Only the parser reads a text as a share: a folder of that name on this
// machine stays one.
#[test]
fn a_local_path_is_never_a_share() {
    let local = Location::local("/smb/nas/Media");
    assert_eq!(local.local_path(), Some(Path::new("/smb/nas/Media")));
    let share = Location::parse("/smb/nas/Media").unwrap();
    assert_ne!(local, share);
    assert_eq!(local.to_string(), share.to_string());
    for text in [
        "/data/smb/nas",
        "smb/nas/Media",
        "/smb",
        "/smbx/nas/Media",
        "",
    ] {
        assert_eq!(Location::parse(text), Ok(Location::local(text)), "{text}");
    }
    let refused = share.on_this_machine().unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
    let refused = share.clone().into_local().unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
    let below = Location::local("/smb/nas/Media/a.bin");
    assert!(!below.lies_in(&share));
    assert!(!share.join("a.bin").lies_in(&local));
}

#[test]
fn a_place_on_a_share_is_named_by_its_parts() {
    let root = Location::parse("/smb/nas/Media").unwrap();
    let file = root.join("shelf").join("a.bin");
    assert_eq!(file, root.join("shelf/a.bin"));
    assert_eq!(file, root.join("./shelf/./a.bin"));
    assert_eq!(file.file_name(), Some("a.bin".as_ref()));
    assert_eq!(file.parent(), Some(root.join("shelf")));
    assert_eq!(root.join(""), root);
    assert_eq!((root.parent(), root.file_name()), (None, None));
    assert!(file.lies_in(&root) && file.lies_in(&file));
    assert!(!root.lies_in(&file));
    assert!(!root.join("shelf2").lies_in(&root.join("shelf")));
    assert!(!file.lies_in(&Location::parse("/smb/nas:445/Media").unwrap()));
}

// A name the server cannot hold keeps its place, and is refused by every use
// of it, before any connection is asked for.
#[test]
fn a_refused_name_is_told_at_its_first_use() {
    let threads = threads();
    let disk = Disk::with_shares(Arc::new(Down), threads.handle().clone());
    let root = Location::parse("/smb/nas/Media/shelf").unwrap();
    for (name, why) in [
        ("a?", NameRefused::ForbiddenChar('?')),
        ("..", NameRefused::DotDot),
        ("/etc", NameRefused::Separator),
        ("ends.", NameRefused::TrailingSpaceOrDot),
    ] {
        let at = root.join(name).join("b.bin");
        assert_eq!(at.file_name(), Some("b.bin".as_ref()));
        assert_eq!(at.parent(), Some(root.join(name)));
        assert!(at.lies_in(&root.join(name)) && at.lies_in(&root));
        assert!(!root.lies_in(&at));
        assert!(at.local_path().is_none());
        for refused in [
            disk.stat_blocking(&at).map(|_| ()),
            disk.open_blocking(&at, OpenMode::ReadWrite).map(|_| ()),
            disk.rename_blocking(&at, &at),
            disk.copy_blocking(&at, &at),
        ] {
            let refused = refused.unwrap_err();
            assert_eq!(
                refused.cause(),
                Cause::Other(io::ErrorKind::InvalidFilename)
            );
            assert_eq!(share_error(&refused), Some(&ShareError::NameInvalid(why)));
        }
    }
    let above = root.join("a?").parent();
    assert_eq!(above, Some(root));
}

#[cfg(unix)]
#[test]
fn a_name_that_is_no_text_is_refused() {
    use std::os::unix::ffi::OsStrExt;
    let held = fixture(ROOM);
    let at = held.folder.join(std::ffi::OsStr::from_bytes(b"a\xff"));
    assert_eq!(
        cause(held.disk.exists_blocking(&at)),
        Cause::Other(io::ErrorKind::InvalidFilename)
    );
}

// Errors.

fn share_error(error: &DiskError) -> Option<&ShareError> {
    error.io().get_ref()?.downcast_ref()
}

// Every refusal has its cause, which it keeps through an `io::Error` along
// with itself, and the kind of that error reads the same.
#[test]
fn a_shares_refusal_has_a_cause_and_is_kept() {
    let other = Cause::Other;
    let name = NameRefused::Dot;
    for (error, cause) in [
        (ShareError::Dial(DialRefused::Unreachable), Cause::Offline),
        (ShareError::ConnectionLost, Cause::Offline),
        (ShareError::ServerUnresponsive, Cause::Offline),
        (ShareError::SignInRefused, Cause::Permission),
        (ShareError::GuestRefused, Cause::Permission),
        (ShareError::EncryptionRequired, Cause::Permission),
        (
            ShareError::SessionRefused,
            other(io::ErrorKind::ConnectionRefused),
        ),
        (
            ShareError::EncryptionUnavailable,
            other(io::ErrorKind::ConnectionRefused),
        ),
        (ShareError::Tampered, other(io::ErrorKind::InvalidData)),
        (ShareError::AccessDenied, Cause::Permission),
        (ShareError::NotFound, Cause::NotFound),
        (ShareError::AlreadyExists, Cause::Exists),
        (
            ShareError::NotADirectory,
            other(io::ErrorKind::NotADirectory),
        ),
        (ShareError::IsADirectory, other(io::ErrorKind::IsADirectory)),
        (
            ShareError::DirectoryNotEmpty,
            other(io::ErrorKind::DirectoryNotEmpty),
        ),
        (ShareError::InUse, other(io::ErrorKind::ResourceBusy)),
        (ShareError::ReadOnly, Cause::Permission),
        (ShareError::NoRoom, Cause::NoSpace),
        (ShareError::QuotaExceeded, Cause::Quota),
        (
            ShareError::NameInvalid(name),
            other(io::ErrorKind::InvalidFilename),
        ),
        (ShareError::LinksUnsupported, Cause::Unsupported),
        (ShareError::CopyUnsupported, Cause::Unsupported),
        (ShareError::SparseUnsupported, Cause::Unsupported),
        (ShareError::ReserveUnsupported, Cause::Unsupported),
        (ShareError::IsALink, other(io::ErrorKind::InvalidInput)),
        (ShareError::DifferentShare, Cause::CrossDevice),
        (
            ShareError::TooLarge { size: 2, cap: 1 },
            other(io::ErrorKind::FileTooLarge),
        ),
        (
            ShareError::ShortWrite { sent: 2, wrote: 1 },
            other(io::ErrorKind::WriteZero),
        ),
        (ShareError::FlushUnsupported, Cause::Unsupported),
        (
            ShareError::VerifyFailed(VerifyFailure::ContentDiffers),
            other(io::ErrorKind::InvalidData),
        ),
        (
            ShareError::ResumeRefused(ResumeRefusal::Missing),
            other(io::ErrorKind::StaleNetworkFileHandle),
        ),
        (
            ShareError::CheckpointUnreadable,
            other(io::ErrorKind::InvalidData),
        ),
        (
            ShareError::ShareNotFound,
            other(io::ErrorKind::ConnectionRefused),
        ),
        (
            ShareError::Protocol {
                command: Command::Create,
                status: 0xC000_0001,
            },
            other(io::ErrorKind::Other),
        ),
        (ShareError::Malformed, other(io::ErrorKind::InvalidData)),
    ] {
        let told = DiskError::from(error.clone());
        assert_eq!(told.cause(), cause, "{error:?}");
        assert_eq!(
            told.is_out_of_space(),
            crate::operations::is_out_of_space(told.io())
        );
        let again = DiskError::from(io::Error::from(told));
        assert_eq!(again.cause(), cause, "{error:?}");
        assert_eq!(share_error(&again), Some(&error));
    }
}

#[test]
fn a_share_out_of_reach_is_offline() {
    let threads = threads();
    let disk = Disk::with_shares(Arc::new(Down), threads.handle().clone());
    let at = Location::parse("/smb/nas/Media/a.bin").unwrap();
    let refused = disk.exists_blocking(&at).unwrap_err();
    assert_eq!(refused.cause(), Cause::Offline);
    let again = DiskError::from(io::Error::from(refused));
    assert_eq!(again.cause(), Cause::Offline);

    let disk = Disk::with_shares(Arc::new(Held::default()), threads.handle().clone());
    assert_eq!(cause(disk.exists_blocking(&at)), Cause::Unsupported);
}

// A connection that goes takes what was opened over it, and a listing says
// so once and ends.
#[test]
fn what_was_open_is_offline_once_the_connection_goes() {
    let held = fixture(ROOM);
    let at = held.folder.join("a.bin");
    both_tests::put(&held.disk, &at, b"lantern");
    let read = held.disk.open_blocking(&at, OpenMode::Read).unwrap();
    let work = held.disk.open_blocking(&at, OpenMode::Existing).unwrap();
    let folder = held.disk.folder_blocking(&held.folder).unwrap();
    let mut listing = held.disk.list_blocking(&held.folder).unwrap();

    held.threads
        .block_on(held.connection.clone_handle().close());
    assert_eq!(cause(read.read_at(0, &mut [0; 4])), Cause::Offline);
    assert_eq!(cause(work.write_all_at(0, b"x")), Cause::Offline);
    assert_eq!(cause(work.sync()), Cause::Offline);
    assert_eq!(cause(folder.kind_of("a.bin")), Cause::Offline);
    assert_eq!(cause(listing.next().unwrap()), Cause::Offline);
    assert!(listing.next().is_none());
    assert_eq!(cause(held.disk.stat_blocking(&at)), Cause::Offline);
}

#[test]
fn a_flush_the_server_cannot_give_is_not_offered() {
    let held = fixture(ROOM);
    let file = held
        .disk
        .open_blocking(&held.folder.join("a.bin"), OpenMode::CreateNew)
        .unwrap();
    file.write_all_at(0, b"lantern").unwrap();
    held.media.fail_next_flush(ShareError::FlushUnsupported);
    assert_eq!(cause(file.sync()), Cause::Unsupported);
    assert_eq!(held.media.durable_bytes(&path("a.bin")), Some(0));
    let _ = file.sync().unwrap();
    assert_eq!(held.media.durable_bytes(&path("a.bin")), Some(7));
}

// Until the process is given its shares there are none, and it is given them
// once. The one test that touches what the whole process shares.
#[test]
fn a_process_is_given_its_shares_once() {
    let at = Location::parse("/smb/nas/Media").unwrap();
    let here = tempfile::tempdir().unwrap();
    let here = Location::local(here.path());
    for refused in [
        Disk::local().stat_blocking(&at).map(|_| ()),
        Disk::local().list_blocking(&at).map(|_| ()),
        Disk::local()
            .open_blocking(&at.join("a"), OpenMode::Read)
            .map(|_| ()),
        Disk::local().rename_blocking(&at.join("a"), &at.join("b")),
        Disk::local().folder_blocking(&at).map(|_| ()),
    ] {
        assert_eq!(cause(refused), Cause::Unsupported);
    }

    let threads = threads();
    let media = MemoryShare::new(ROOM);
    let source = |share: Share| {
        let key = ShareKey::new("nas", None, "Media").unwrap();
        Arc::new(Held(HashMap::from([(key, share)])))
    };
    install_shares(source(media.share()), threads.handle().clone()).unwrap();
    assert!(Disk::local().stat_blocking(&at).unwrap().is_folder());
    assert_eq!(
        install_shares(source(media.share()), threads.handle().clone()),
        Err(SharesInstalled)
    );
    assert!(Disk::local().stat_blocking(&here).unwrap().is_folder());
}

// Verbs.

#[test]
fn a_look_says_what_a_share_knows() {
    let held = fixture(ROOM);
    let at = held.folder.join("shelf").join("a.bin");
    let missing = held.disk.stat_blocking(&at).unwrap_err();
    assert_eq!(missing.cause(), Cause::NotFound);
    held.disk
        .create_dir_all_blocking(&at.parent().unwrap())
        .unwrap();
    both_tests::put(&held.disk, &at, b"lantern");
    let found = held.disk.stat_blocking(&at).unwrap();
    assert!(found.is_plain_file() && !found.redirects);
    assert_eq!(found.len, 7);
    assert!(found.modified.is_some() && found.created.is_some());
    assert!(found.accessed.is_some());
    assert!(found.permissions.is_none() && found.owner.is_none());
    assert!(found.allocated.is_none());
    assert_eq!(found.id, Some(held.disk.identity_blocking(&at).unwrap()));
    assert_eq!(held.disk.stat_entry_blocking(&at).unwrap().id, found.id);
    assert_eq!(held.disk.canonicalize_blocking(&at).unwrap(), at);

    // The root has no entry of its own.
    let root = held.disk.stat_blocking(&held.folder).unwrap();
    assert!(root.is_folder() && root.id.is_none());
    assert!(held.disk.exists_blocking(&held.folder).unwrap());
    assert_eq!(
        cause(held.disk.identity_blocking(&held.folder)),
        Cause::Unsupported
    );
    assert_eq!(
        cause(held.disk.list_blocking(&at)),
        Cause::Other(io::ErrorKind::NotADirectory)
    );
    for folder in [&held.folder, &held.folder.join("shelf")] {
        assert_eq!(cause(held.disk.sync_blocking(folder)), Cause::Unsupported);
    }
}

#[test]
fn an_open_file_answers_for_itself() {
    let held = fixture(ROOM);
    let at = held.folder.join("a.bin");
    let work = held.disk.open_blocking(&at, OpenMode::ReadWrite).unwrap();
    work.write_all_at(4, b"tern").unwrap();
    work.write_all_at(0, b"lan").unwrap();
    assert_eq!(work.read_up_to(64).unwrap(), b"lan\0tern");
    work.set_len(3).unwrap();
    let found = work.stat().unwrap();
    assert_eq!((found.kind, found.len), (EntryKind::File, 3));
    assert_eq!(work.makes_holes(), Some(true));
    assert_eq!(
        work.hint(CacheHint::WillNeed, 0, 3).unwrap(),
        HintAnswer::NotOffered
    );
    assert!(!work.wants_write_out());
    assert_eq!(cause(work.start_write_out()), Cause::Unsupported);
    assert_eq!(cause(work.map(3)), Cause::Unsupported);
    // Open to be changed, it is no one else's to write.
    assert_eq!(
        cause(held.disk.open_blocking(&at, OpenMode::Existing)),
        Cause::Other(io::ErrorKind::ResourceBusy)
    );
    assert_eq!(cause(work.into_local()), Cause::Unsupported);
    let _ = held.disk.sync_blocking(&at).unwrap();
    assert_eq!(held.media.durable_bytes(&path("a.bin")), Some(3));

    // Opened to be read, it is not changed.
    for mode in [OpenMode::Read, OpenMode::ReadNoWait] {
        let read = held.disk.open_blocking(&at, mode).unwrap();
        assert_eq!(cause(read.write_all_at(0, b"x")), Cause::Permission);
        assert_eq!(cause(read.set_len(0)), Cause::Permission);
        assert_eq!(cause(read.mark_sparse()), Cause::Permission);
        assert_eq!(cause(read.reserve(64)), Cause::Permission);
        assert_eq!(read.len().unwrap(), 3);
    }
    assert_eq!(held.media.file_bytes(&path("a.bin")).unwrap(), b"lan");
}

#[test]
fn a_read_only_file_is_refused_as_not_permitted() {
    let held = fixture(ROOM);
    let at = held.folder.join("a.bin");
    both_tests::put(&held.disk, &at, b"lantern");
    assert!(held.media.set_read_only(&path("a.bin")));
    assert_eq!(
        cause(held.disk.remove_file_blocking(&at)),
        Cause::Permission
    );
    let refused = held.disk.open_blocking(&at, OpenMode::Existing);
    assert_eq!(cause(refused), Cause::Permission);
}

// A share without links or copies of its own says so of a link, and its file
// is copied by reading it.
#[test]
fn a_share_without_its_own_copy_is_read_and_written() {
    let held = fixture(ROOM);
    let (from, to) = (held.folder.join("a.bin"), held.folder.join("b.bin"));
    both_tests::put(&held.disk, &from, b"lantern");
    held.media.set_links_supported(false);
    held.media.set_copy_supported(false);
    assert_eq!(
        cause(held.disk.hard_link_blocking(&from, &to)),
        Cause::Unsupported
    );
    held.disk.copy_blocking(&from, &to).unwrap();
    assert_eq!(held.media.file_bytes(&path("b.bin")).unwrap(), b"lantern");
    // One file under both names keeps what it holds.
    held.disk.copy_blocking(&from, &from).unwrap();
    assert_eq!(held.media.file_bytes(&path("a.bin")).unwrap(), b"lantern");

    let missing = held.folder.join("c.bin");
    assert_eq!(
        cause(held.disk.copy_blocking(&missing, &to)),
        Cause::NotFound
    );
    assert_eq!(held.media.file_bytes(&path("b.bin")).unwrap(), b"lantern");
}

// No name goes from one storage to another, and the bytes do.
#[test]
fn between_two_storages_only_a_copy_goes() {
    let held = fixture(ROOM);
    let dir = tempfile::tempdir().unwrap();
    let local = Location::local(dir.path());
    let long: Vec<u8> = (0..COPY_BUFFER_BYTES as u32 * 2 + 77)
        .map(|byte| (byte / 5) as u8)
        .collect();
    for (from, to) in [
        (&local, &held.folder),
        (&held.folder, &held.other),
        (&held.other, &local),
    ] {
        let (long_from, short_from) = (from.join("long"), from.join("short"));
        for (at, bytes) in [(&long_from, &long[..]), (&short_from, b"lantern")] {
            if !held.disk.exists_blocking(at).unwrap() {
                both_tests::put(&held.disk, at, bytes);
            }
        }
        let made = to.join("made");
        for refused in [
            held.disk.rename_blocking(&long_from, &made),
            held.disk.rename_no_replace_blocking(&long_from, &made),
            held.disk.hard_link_blocking(&long_from, &made),
        ] {
            assert_eq!(cause(refused), Cause::CrossDevice);
        }
        assert!(!held.disk.exists_blocking(&made).unwrap());

        held.disk.copy_blocking(&long_from, &made).unwrap();
        assert!(held.disk.read_blocking(&made).unwrap() == long);
        // The shorter one leaves nothing of what it replaces.
        held.disk.copy_blocking(&short_from, &made).unwrap();
        assert_eq!(held.disk.read_blocking(&made).unwrap(), b"lantern");
        assert!(held.disk.read_blocking(&long_from).unwrap() == long);
    }
}

#[test]
fn a_name_under_an_open_folder_stays_in_it() {
    let held = fixture(ROOM);
    let root = held.disk.open_folder_blocking(&held.folder).unwrap();
    root.create_dir_all("shelf/inner".as_ref()).unwrap();
    root.create_dir_all("shelf/inner".as_ref()).unwrap();
    let deep = Path::new("shelf/inner/a.bin");
    let missing = root.open(deep, OpenMode::Read).err().unwrap();
    assert!(missing.is_not_found());
    root.open(deep, OpenMode::ReadWrite)
        .unwrap()
        .write_all_at(0, b"lantern")
        .unwrap();
    let found = root.look(deep).unwrap();
    assert!(found.is_file && found.len == 7 && found.modified.is_some());
    assert!(!root.look("shelf".as_ref()).unwrap().is_file);
    let kept = root.open(deep, OpenMode::Read).unwrap();
    assert_eq!(kept.read_on(4).unwrap(), b"lant");

    for name in ["../a.bin", "/a.bin", "shelf/../../a.bin"] {
        let name = Path::new(name);
        assert!(matches!(
            root.open(name, OpenMode::ReadWrite),
            Err(Walk::Outside)
        ));
        assert!(matches!(root.look(name), Err(Walk::Outside)));
        assert!(matches!(root.create_dir_all(name), Err(Walk::Outside)));
    }
    let Err(Walk::Failed(refused)) = root.look("shelf/a?".as_ref()) else {
        panic!("the name should be refused");
    };
    assert_eq!(
        refused.cause(),
        Cause::Other(io::ErrorKind::InvalidFilename)
    );

    // An entry is one name, directly in the folder.
    for name in ["", ".", "..", "shelf/inner"] {
        assert_eq!(
            cause(root.remove_dir(name.as_ref())),
            Cause::Other(io::ErrorKind::InvalidFilename),
            "{name}"
        );
    }
    let shelf = root.entry_folder("shelf".as_ref()).unwrap();
    assert_eq!(
        shelf.entry_kind("inner".as_ref()).unwrap(),
        EntryKind::Folder
    );
    let inner = held.folder.join("shelf");
    assert_eq!(
        shelf.identity().unwrap(),
        held.disk.stat_blocking(&inner).unwrap().id
    );
    assert_eq!(root.identity().unwrap(), None);
    let file = held.folder.join(deep);
    assert_eq!(
        cause(held.disk.folder_blocking(&file)),
        Cause::Other(io::ErrorKind::NotADirectory)
    );
}

// Links, told as themselves and never followed.

const MODES: [OpenMode; 7] = [
    OpenMode::Read,
    OpenMode::ReadNoWait,
    OpenMode::Existing,
    OpenMode::CreateNew,
    OpenMode::CreateNewPrivate,
    OpenMode::ReadWrite,
    OpenMode::Replace,
];

const LINK: Cause = Cause::Other(io::ErrorKind::InvalidInput);

// "theirs" with "a.bin" in it, and in "ours" a link to each of the two.
fn linked() -> Fixture {
    let held = fixture(ROOM);
    for name in ["theirs", "ours"] {
        let folder = held.folder.join(name);
        held.disk.create_dir_blocking(&folder).unwrap();
    }
    let theirs = held.folder.join("theirs").join("a.bin");
    both_tests::put(&held.disk, &theirs, b"theirs");
    assert!(held.media.add_link(&path("ours/folder"), &path("theirs")));
    assert!(
        held.media
            .add_link(&path("ours/file"), &path("theirs/a.bin"))
    );
    held
}

fn theirs_is_whole(held: &Fixture) {
    let bytes = held.media.file_bytes(&path("theirs/a.bin"));
    assert_eq!(bytes.as_deref(), Some(&b"theirs"[..]));
    assert_eq!(held.media.names(&path("theirs")).unwrap().len(), 1);
}

#[test]
fn a_link_is_looked_at_as_itself() {
    let held = linked();
    let ours = held.folder.join("ours");
    for name in ["folder", "file"] {
        let at = ours.join(name);
        for found in [
            held.disk.stat_blocking(&at).unwrap(),
            held.disk.stat_entry_blocking(&at).unwrap(),
        ] {
            assert!(found.is_link() && found.redirects, "{name}");
            assert!(!found.is_plain_file() && !found.is_folder());
        }
        assert!(held.disk.exists_blocking(&at).unwrap());
    }
    let theirs = held.folder.join("theirs");
    assert_ne!(
        held.disk.identity_blocking(&ours.join("folder")).unwrap(),
        held.disk.identity_blocking(&theirs).unwrap()
    );
    for entry in held.disk.list_blocking(&ours).unwrap() {
        assert_eq!(entry.unwrap().kind_blocking().unwrap(), EntryKind::Link);
    }
}

#[test]
fn a_link_is_never_opened_listed_or_changed() {
    let held = linked();
    let ours = held.folder.join("ours");
    let (file, folder) = (ours.join("file"), ours.join("folder"));
    for mode in MODES {
        let refused = cause(held.disk.open_blocking(&file, mode));
        match mode {
            OpenMode::CreateNew | OpenMode::CreateNewPrivate => assert_eq!(refused, Cause::Exists),
            OpenMode::Read
            | OpenMode::ReadNoWait
            | OpenMode::Existing
            | OpenMode::ReadWrite
            | OpenMode::Replace => assert_eq!(refused, LINK, "{mode:?}"),
        }
    }
    assert_eq!(cause(held.disk.read_blocking(&file)), LINK);
    assert_eq!(cause(held.disk.write_blocking(&file, b"x")), LINK);
    assert_eq!(cause(held.disk.sync_blocking(&file)), LINK);
    assert_eq!(cause(held.disk.list_blocking(&folder)), LINK);
    assert_eq!(cause(held.disk.folder_blocking(&folder)), LINK);
    for at in [&file, &folder] {
        let permissions = some_permissions(true);
        let refused = held.disk.set_permissions_blocking(at, permissions);
        assert_eq!(cause(refused), LINK);
    }
    theirs_is_whole(&held);
}

#[test]
fn a_link_is_neither_copied_nor_copied_over() {
    let held = linked();
    let dir = tempfile::tempdir().unwrap();
    let local = Location::local(dir.path());
    let link = held.folder.join("ours").join("file");
    for to in [&local, &held.folder, &held.other] {
        let to = to.join("made");
        assert_eq!(cause(held.disk.copy_blocking(&link, &to)), LINK, "{to}");
        assert!(!held.disk.exists_blocking(&to).unwrap(), "{to}");
    }
    for from in [&local, &held.folder, &held.other] {
        let from = from.join("mine");
        both_tests::put(&held.disk, &from, b"mine");
        assert_eq!(cause(held.disk.copy_blocking(&from, &link)), LINK, "{from}");
    }
    theirs_is_whole(&held);
}

#[test]
fn a_link_leads_out_of_an_open_folder() {
    let held = linked();
    let ours = held.folder.join("ours");
    let root = held.disk.open_folder_blocking(&ours).unwrap();
    for name in ["file", "folder", "folder/a.bin", "folder/made"] {
        let name = Path::new(name);
        assert!(matches!(root.look(name), Err(Walk::Outside)));
        assert!(matches!(root.create_dir_all(name), Err(Walk::Outside)));
        for mode in MODES {
            assert!(matches!(root.open(name, mode), Err(Walk::Outside)));
        }
    }
    let root = held.disk.folder_blocking(&ours).unwrap();
    assert_eq!(root.kind_of("folder").unwrap(), EntryKind::Link);
    assert_eq!(cause(root.folder("folder")), LINK);
    assert_eq!(cause(root.open("file")), LINK);
    assert_eq!(cause(root.create_new("file")), Cause::Exists);
    theirs_is_whole(&held);
}

#[test]
fn a_link_is_removed_and_what_it_leads_to_stays() {
    let held = linked();
    let ours = held.folder.join("ours");
    held.disk
        .remove_dir_all_blocking(&ours.join("folder"))
        .unwrap();
    assert_eq!(held.media.names(&path("ours")).unwrap().len(), 1);
    theirs_is_whole(&held);
    held.disk.remove_dir_all_blocking(&ours).unwrap();
    assert!(!held.disk.exists_blocking(&ours).unwrap());
    theirs_is_whole(&held);

    let held = linked();
    let root = held.disk.folder_blocking(&held.folder).unwrap();
    let shelf = root.folder("ours").unwrap();
    shelf.remove_dir_all("folder").unwrap();
    shelf.remove_with_contents().unwrap();
    assert_eq!(cause(root.kind_of("ours")), Cause::NotFound);
    theirs_is_whole(&held);
}

#[test]
fn what_a_share_never_offers_is_refused() {
    let held = fixture(ROOM);
    let at = held.folder.join("a.bin");
    both_tests::put(&held.disk, &at, b"lantern");
    let link = held.folder.join("link");
    let owner = Owner { user: 1, group: 1 };
    for refused in [
        held.disk
            .symlink_blocking("a.bin".as_ref(), &link, LinkTo::File),
        held.disk.read_link_blocking(&at).map(|_| ()),
        held.disk.set_owner_blocking(&at, owner),
    ] {
        assert_eq!(cause(refused), Cause::Unsupported);
    }
    assert!(!held.disk.exists_blocking(&link).unwrap());
}

// The permissions of a file of this machine that is read-only or is not.
fn some_permissions(read_only: bool) -> Permissions {
    let file = tempfile::NamedTempFile::new().unwrap();
    let at = Location::local(file.path());
    let mut permissions = Disk::local()
        .stat_blocking(&at)
        .unwrap()
        .permissions
        .unwrap();
    if read_only {
        permissions.set_readonly(true);
    }
    permissions
}

#[test]
fn of_permissions_a_share_keeps_read_only() {
    let held = fixture(ROOM);
    let at = held.folder.join("a.bin");
    both_tests::put(&held.disk, &at, b"lantern");
    let set = |read_only| {
        held.disk
            .set_permissions_blocking(&at, some_permissions(read_only))
    };
    set(true).unwrap();
    for refused in [
        held.disk.write_blocking(&at, b"x"),
        held.disk.remove_file_blocking(&at),
    ] {
        assert_eq!(cause(refused), Cause::Permission);
    }
    assert_eq!(held.disk.read_blocking(&at).unwrap(), b"lantern");
    set(false).unwrap();
    held.disk.write_blocking(&at, b"oil").unwrap();

    // By its open file too, which goes on.
    let file = held.disk.open_blocking(&at, OpenMode::Existing).unwrap();
    file.set_permissions(some_permissions(true)).unwrap();
    file.write_all_at(0, b"o").unwrap();
    assert_eq!(
        cause(held.disk.remove_file_blocking(&at)),
        Cause::Permission
    );
    file.set_permissions(some_permissions(false)).unwrap();
    drop(file);
    let missing = held.folder.join("b.bin");
    let refused = held
        .disk
        .set_permissions_blocking(&missing, some_permissions(true));
    assert_eq!(cause(refused), Cause::NotFound);
    // A folder goes whole with what is read-only in it.
    set(true).unwrap();
    let shelf = held.folder.join("shelf");
    held.disk.create_dir_blocking(&shelf).unwrap();
    held.disk
        .rename_blocking(&at, &shelf.join("a.bin"))
        .unwrap();
    held.disk.remove_dir_all_blocking(&shelf).unwrap();
}

#[test]
fn room_and_holes_are_told_as_the_share_has_them() {
    let held = fixture(8);
    let at = held.folder.join("a.bin");
    let file = held.disk.open_blocking(&at, OpenMode::CreateNew).unwrap();
    assert_eq!(held.media.is_sparse(&path("a.bin")), Some(false));
    file.mark_sparse().unwrap();
    assert_eq!(held.media.is_sparse(&path("a.bin")), Some(true));
    assert_eq!(cause(file.reserve(9)), Cause::NoSpace);
    held.media.fail_next_reserve(ShareError::QuotaExceeded);
    assert_eq!(cause(file.reserve(4)), Cause::Quota);
    assert_eq!(file.len().unwrap(), 0);
    file.reserve(8).unwrap();
    file.reserve(4).unwrap();
    assert_eq!(file.len().unwrap(), 8);
    drop(file);

    held.media.set_sparse_supported(false);
    held.media.set_reserve_supported(false);
    let file = held.disk.open_blocking(&at, OpenMode::Existing).unwrap();
    assert_eq!(file.makes_holes(), Some(false));
    assert_eq!(cause(file.mark_sparse()), Cause::Unsupported);
    assert_eq!(cause(file.reserve(8)), Cause::Unsupported);
}

// Placing a delivery by name.

#[test]
fn a_delivery_on_one_share_is_placed_by_name() {
    use crate::runtime::fs::{LinkRefused, PlacedBy, Placement, Placing, place_for_delivery};

    let held = fixture(ROOM);
    let place =
        |src: &Location, dst: &Location| place_for_delivery(&held.disk, src, dst, Placing::ByName);
    let at = held.folder.join("a.bin");
    let shelf = held.folder.join("shelf");
    held.disk.create_dir_blocking(&shelf).unwrap();
    both_tests::put(&held.disk, &at, b"lantern");
    let id = held.disk.identity_blocking(&at).unwrap();
    let placed = shelf.join("a.bin");
    // By the server's own rename, which refuses a taken name.
    assert!(matches!(
        place(&at, &placed).unwrap(),
        Placement::Placed(PlacedBy::ExclusiveRename)
    ));
    assert_eq!(held.disk.identity_blocking(&placed).unwrap(), id);
    assert_eq!(cause(held.disk.stat_blocking(&at)), Cause::NotFound);

    // A name that is taken stays what it was, and so does the source.
    both_tests::put(&held.disk, &at, b"oil");
    assert_eq!(cause(place(&at, &placed)), Cause::Exists);
    assert_eq!(held.disk.read_blocking(&placed).unwrap(), b"lantern");
    assert_eq!(held.disk.read_blocking(&at).unwrap(), b"oil");
    assert_eq!(cause(place(&shelf, &held.folder)), Cause::Exists);

    // A folder goes whole.
    let store = held.folder.join("store");
    assert!(matches!(
        place(&shelf, &store).unwrap(),
        Placement::Placed(PlacedBy::FolderRename)
    ));
    assert_eq!(
        held.disk.read_blocking(&store.join("a.bin")).unwrap(),
        b"lantern"
    );

    // A link is neither followed nor taken along.
    assert!(held.media.add_link(&path("way"), &path("a.bin")));
    let link = held.folder.join("way");
    let refused = io::Error::from(place(&link, &store.join("way")).unwrap_err());
    assert_eq!(LinkRefused::of(&refused).expect("a typed refusal").at, link);
    assert!(held.disk.stat_entry_blocking(&link).unwrap().redirects);

    // Nothing is renamed off a share.
    let here = tempfile::tempdir().unwrap();
    for elsewhere in [
        held.other.join("a.bin"),
        Location::local(here.path().join("a.bin")),
    ] {
        assert!(matches!(
            place(&at, &elsewhere).unwrap(),
            Placement::Copy { .. }
        ));
        assert_eq!(cause(held.disk.stat_blocking(&elsewhere)), Cause::NotFound);
    }
    assert_eq!(held.disk.read_blocking(&at).unwrap(), b"oil");
}

// A blocking call stands until the share has answered, wherever it is made,
// as one to this machine's own disks does.
#[test]
fn a_blocking_call_is_answered_on_a_thread_that_drives_async_work() {
    let held = fixture(ROOM);
    let at = held.folder.join("a.bin");
    let one = Builder::new_current_thread().build().unwrap();
    for (threads, bytes) in [(&held.threads, b"lantern"), (&one, b"copper!")] {
        threads.block_on(async {
            held.disk.write_blocking(&at, bytes).unwrap();
            assert_eq!(held.disk.read_blocking(&at).unwrap(), bytes);
        });
    }
    // On a worker too, not only on the thread that waits for the runtime.
    let (disk, there) = (held.disk.clone(), at.clone());
    let read = held
        .threads
        .spawn(async move { disk.read_blocking(&there) });
    let read = held.threads.block_on(read).unwrap().unwrap();
    assert_eq!(read, b"copper!");
}

// The measures taken of storage.

#[test]
fn a_share_is_network_storage_and_is_never_measured() {
    use crate::operations::disk::volume::Volume;
    use crate::operations::disk::{ProbeStore, probe_once};
    use crate::runtime::system_probe::startup_disk_measurement;

    // No share answers here, so anything asked of one would be told.
    let at = Location::parse("/smb/nas/Media/work").unwrap();
    assert!(startup_disk_measurement(&at).random_read_iops > 0.0);
    let here = tempfile::tempdir().unwrap();
    let volume = Arc::new(Volume::new(None, "nas".to_owned()));
    let store = ProbeStore::open(here.path());
    probe_once(Arc::clone(&volume), at, store)().unwrap();
    assert_eq!(
        volume.write_rate.load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(std::fs::read_dir(here.path()).unwrap().count(), 0);
}

// Text.

#[test]
fn a_saved_text_that_names_no_share_stays_a_path_on_this_machine() {
    let share = "/smb/nas:1445/Media/work/lantern";
    let at = Location::from_text(share);
    assert!(at.share_key().is_some());
    assert_eq!(at.exact_text().as_deref(), Some(share));
    for text in ["/smb", "/smb/nas", "/downloads/complete", "relative/work"] {
        let at = Location::from_text(text);
        assert_eq!(at.local_path(), Some(std::path::Path::new(text)), "{text}");
        assert_eq!(at.exact_text().as_deref(), Some(text));
    }
}

#[test]
fn locations_are_ordered_this_machine_first() {
    let mut order =
        ["/smb/nas/Media/b", "/work/b", "/smb/nas/Media/a", "/work/a"].map(Location::from_text);
    order.sort();
    assert_eq!(
        order.map(|at| at.to_string()),
        ["/work/a", "/work/b", "/smb/nas/Media/a", "/smb/nas/Media/b"]
    );
}
