// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which filesystem a path is on, and the names that filesystem takes.
//
// This is the one place that reads it: the system report and the tuner take
// the filesystem from here, and so do the rules for naming a file. On Linux
// the filesystem's own number tells a share, FAT, exFAT and NTFS apart, and
// the mount table names every other, one a helper program serves among them.
// On macOS and Windows the mount or the volume names it.
//
// The names a filesystem takes are a fact about its device, so they are
// asked once for each and held (`holes::DeviceAnswers`): a folder asked
// after later on that device costs one look at the folder. They are asked
// for a job's or a torrent's folders, never for a file or a write, and never
// on the async runtime.

use std::path::{Path, PathBuf};

use super::holes::{DeviceAnswers, device_of};
use crate::runtime::system_profile::FilesystemType;
use crate::store::{Disk, Location, LocationRef};

// The names a filesystem takes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NameRules {
    // Any but a separator and a NUL.
    #[default]
    Portable,
    // Windows' own: no `<>:"|?*`, no trailing dot or space, no device name.
    Windows,
}

impl NameRules {
    // The rules of the machine Weaver runs on.
    pub const HOST: Self = if cfg!(windows) {
        Self::Windows
    } else {
        Self::Portable
    };

    // The rules a name must keep to be taken under both.
    pub fn stricter(self, other: Self) -> Self {
        match (self, other) {
            (Self::Portable, Self::Portable) => Self::Portable,
            (Self::Windows, _) | (_, Self::Windows) => Self::Windows,
        }
    }
}

static ANSWERS: DeviceAnswers<NameRules> = DeviceAnswers::new();

// The names the filesystem `at` is on takes, read at the nearest of its
// ancestors that exists. Windows' for every folder on a Windows host and for
// every share, which are not looked at. A filesystem that does not answer is
// taken to keep the host's rules, and is asked again next time.
pub fn name_rules(at: &Location) -> NameRules {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(rules) = at
        .local_path()
        .and_then(crate::runtime::fs::test_devices::names_of)
    {
        return rules;
    }
    rules_of(at, NameRules::HOST, &ANSWERS, nearest, look)
}

fn rules_of(
    at: &Location,
    host: NameRules,
    answers: &DeviceAnswers<NameRules>,
    nearest: impl FnOnce(&Path) -> Option<(PathBuf, Option<u64>)>,
    look: impl FnOnce(&Path) -> Option<FilesystemType>,
) -> NameRules {
    let (NameRules::Portable, Some(path)) = (host, at.local_path()) else {
        return NameRules::Windows;
    };
    let Some((existing, device)) = nearest(path) else {
        return host;
    };
    answers.answer(device, || look(&existing).as_ref().map(names_on))
}

// The names a filesystem takes. A block device a helper program serves is
// NTFS or exFAT in every case the mount table leaves unnamed.
fn names_on(filesystem: &FilesystemType) -> NameRules {
    match filesystem {
        FilesystemType::Ntfs
        | FilesystemType::ExFat
        | FilesystemType::Fat
        | FilesystemType::Smb
        | FilesystemType::FuseBlock => NameRules::Windows,
        FilesystemType::Ext4
        | FilesystemType::Xfs
        | FilesystemType::Zfs
        | FilesystemType::Btrfs
        | FilesystemType::Apfs
        | FilesystemType::Nfs
        | FilesystemType::Unknown(_) => NameRules::Portable,
    }
}

// The filesystem `path` is on, read at the nearest of its ancestors that
// exists; unknown, with no name, when it cannot be read.
pub(crate) fn filesystem(path: &Path) -> FilesystemType {
    nearest(path)
        .and_then(|(existing, _)| look(&existing))
        .unwrap_or_else(|| FilesystemType::Unknown(String::new()))
}

// The nearest ancestor of `path` that exists, `path` first, and its device.
fn nearest(path: &Path) -> Option<(PathBuf, Option<u64>)> {
    path.ancestors().find_map(|at| {
        // A relative path ends in the folder Weaver runs in.
        let at = if at.as_os_str().is_empty() {
            Path::new(".")
        } else {
            at
        };
        let found = Disk::local().stat_blocking(LocationRef::local(at)).ok()?;
        Some((at.to_path_buf(), device_of(&found)))
    })
}

// The filesystem numbers `statfs` reports for the filesystems whose names
// follow Windows' rules, and for NFS. A share's is told by its number, as
// one can be mounted under any type name.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn by_number(magic: u64) -> Option<FilesystemType> {
    // Numbers `libc` has no names for.
    const CIFS: u64 = 0xFF53_4D42;
    const SMB2: u64 = 0xFE53_4D42;
    const EXFAT: u64 = 0x2011_BAB0;
    const NTFS: u64 = 0x5346_544E;
    const NTFS3: u64 = 0x7366_746E;
    const SMB: u64 = libc::SMB_SUPER_MAGIC as u64;
    const FAT: u64 = libc::MSDOS_SUPER_MAGIC as u64;
    const NFS: u64 = libc::NFS_SUPER_MAGIC as u64;
    match magic {
        SMB | CIFS | SMB2 => Some(FilesystemType::Smb),
        FAT => Some(FilesystemType::Fat),
        EXFAT => Some(FilesystemType::ExFat),
        NTFS | NTFS3 => Some(FilesystemType::Ntfs),
        NFS => Some(FilesystemType::Nfs),
        _ => None,
    }
}

// The filesystem the directory `existing` is on.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn look(existing: &Path) -> Option<FilesystemType> {
    use std::os::unix::ffi::OsStrExt;

    let c_path = std::ffi::CString::new(existing.as_os_str().as_bytes()).ok()?;
    // SAFETY: `statfs` fills a zeroed `libc::statfs` for a valid C string
    // path; the return code is checked before any field is read.
    let magic = unsafe {
        let mut stat: libc::statfs = std::mem::zeroed();
        (libc::statfs(c_path.as_ptr(), &mut stat) == 0)
            .then_some((stat.f_type as u64) & 0xFFFF_FFFF)
    };
    magic.and_then(by_number).or_else(|| {
        Some(FilesystemType::named(
            &super::host_share::read_mount(existing)?.kind,
        ))
    })
}

// The mount's own record names it, so no helper process is asked.
#[cfg(target_vendor = "apple")]
fn look(existing: &Path) -> Option<FilesystemType> {
    let stat = super::storage_kind::mount_stat(existing)?;
    let text = |field: &[libc::c_char]| {
        // SAFETY: the field is a NUL-terminated array `statfs` filled.
        unsafe { std::ffi::CStr::from_ptr(field.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    };
    Some(apple_filesystem(
        &text(&stat.f_fstypename),
        &text(&stat.f_mntfromname),
    ))
}

// The filesystem of a mount macOS names `kind`, mounted from `source`. One
// served by a file system extension is named `lifs`, whichever it is, and
// its source starts with its own name (`exfat://disk4s1`).
#[cfg(any(test, target_vendor = "apple"))]
fn apple_filesystem(kind: &str, source: &str) -> FilesystemType {
    const EXTENSION: &str = "lifs";
    match source.split_once("://") {
        Some((served, _)) if kind == EXTENSION => FilesystemType::named(served),
        _ => FilesystemType::named(kind),
    }
}

// The volume behind the directory answers the name.
#[cfg(windows)]
fn look(existing: &Path) -> Option<FilesystemType> {
    use windows_sys::Win32::Storage::FileSystem::GetVolumeInformationW;

    let real = Disk::local()
        .canonicalize_blocking(&Location::local(existing))
        .ok();
    let real = real.as_ref().and_then(Location::local_path);
    let root = super::storage_kind::volume_root(real.unwrap_or(existing))?;
    let mut name = [0u16; 64];
    // SAFETY: `root` is NUL-terminated; the name buffer is sized as passed.
    let named = unsafe {
        GetVolumeInformationW(
            root.as_ptr(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            name.as_mut_ptr(),
            name.len() as u32,
        )
    };
    let end = name.iter().position(|&c| c == 0).unwrap_or(name.len());
    (named != 0).then(|| FilesystemType::named(&String::from_utf16_lossy(&name[..end])))
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_vendor = "apple",
    windows
)))]
fn look(_: &Path) -> Option<FilesystemType> {
    None
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    // The rules of a folder of a Unix host on the filesystem named `kind`.
    fn rules_on(kind: &str) -> NameRules {
        rules_of(
            &Location::local("/data"),
            NameRules::Portable,
            &DeviceAnswers::new(),
            |at| Some((at.to_path_buf(), Some(7))),
            |_| Some(FilesystemType::named(kind)),
        )
    }

    #[test]
    fn name_rules_follow_the_filesystem() {
        for kind in [
            "exfat",
            "vfat",
            "msdos",
            "ntfs",
            "ntfs3",
            "cifs",
            "smb3",
            "smbfs",
            "fuseblk",
            "fuseblk.ntfs-3g",
        ] {
            assert_eq!(rules_on(kind), NameRules::Windows, "{kind}");
        }
        for kind in [
            "ext4",
            "ext3",
            "xfs",
            "zfs",
            "btrfs",
            "apfs",
            "hfs",
            "nfs4",
            "overlay",
            "fuse",
            "fuse.mergerfs",
            "fuse.unionfs",
            "f2fs",
            "",
        ] {
            assert_eq!(rules_on(kind), NameRules::Portable, "{kind}");
        }
    }

    // Every folder of a Windows host and every share takes Windows names,
    // and nothing is looked at to say so.
    #[test]
    fn name_rules_of_a_share_and_of_a_windows_host_are_windows() {
        let share = Location::from_text("/smb/nas.test/media/tv");
        assert!(share.local_path().is_none());
        for (at, host) in [
            (&share, NameRules::Portable),
            (&share, NameRules::Windows),
            (&Location::local("/data"), NameRules::Windows),
        ] {
            let rules = rules_of(
                at,
                host,
                &DeviceAnswers::new(),
                |_| panic!("looked for a folder"),
                |_| panic!("looked at a filesystem"),
            );
            assert_eq!(rules, NameRules::Windows);
        }
        assert_eq!(name_rules(&share), NameRules::Windows);
    }

    // A device is asked once, and a look that failed is not an answer.
    #[test]
    fn name_rules_are_asked_once_for_a_device_and_a_failed_ask_is_not_held() {
        let answers = DeviceAnswers::new();
        let asked = Cell::new(0);
        let ask = |device: u64, answer: Option<FilesystemType>| {
            rules_of(
                &Location::local("/data/movies"),
                NameRules::Portable,
                &answers,
                |at| Some((at.to_path_buf(), Some(device))),
                |_| {
                    asked.set(asked.get() + 1);
                    answer
                },
            )
        };
        assert_eq!(ask(1, None), NameRules::Portable);
        assert_eq!(ask(1, Some(FilesystemType::ExFat)), NameRules::Windows);
        assert_eq!(ask(1, None), NameRules::Windows);
        assert_eq!(asked.get(), 2);
        assert_eq!(ask(2, Some(FilesystemType::Xfs)), NameRules::Portable);
        assert_eq!(asked.get(), 3);
    }

    #[test]
    fn name_rules_of_two_folders_are_the_stricter() {
        use NameRules::{Portable, Windows};
        assert_eq!(Portable.stricter(Portable), Portable);
        for (a, b) in [(Portable, Windows), (Windows, Portable), (Windows, Windows)] {
            assert_eq!(a.stricter(b), Windows);
        }
    }

    // What the report called each filesystem it knew when it matched a part
    // of the name, and what it calls it now. The rest showed the name the
    // mount gave, as an unknown one still does.
    #[test]
    fn filesystem_labels_are_those_the_report_showed() {
        for (kind, label) in [
            ("APFS", "APFS"),
            ("apfs", "APFS"),
            ("ext4", "ext4"),
            ("xfs", "XFS"),
            ("zfs", "ZFS"),
            ("btrfs", "Btrfs"),
            ("ntfs", "NTFS"),
            ("NTFS", "NTFS"),
            ("ntfs3", "NTFS"),
            ("fuseblk.ntfs-3g", "NTFS"),
            ("nfs", "NFS"),
            ("nfs4", "NFS"),
            ("smbfs", "SMB"),
            ("smb3", "SMB"),
            ("cifs", "SMB"),
            ("fuseblk", "fuseblk"),
            ("fuse", "fuse"),
            ("overlay", "overlay"),
            ("ext3", "ext3"),
            ("ReFS", "ReFS"),
            ("", "Unknown"),
        ] {
            assert_eq!(FilesystemType::named(kind).label(), label, "{kind}");
        }
        // Known now, and shown by its own name before.
        for (kind, label) in [("exfat", "exFAT"), ("vfat", "FAT"), ("msdos", "FAT")] {
            assert_eq!(FilesystemType::named(kind).label(), label, "{kind}");
        }
        // Part of a name says nothing: this read as NFS.
        assert_eq!(
            FilesystemType::named("fuse.unionfs"),
            FilesystemType::Unknown("fuse.unionfs".to_owned())
        );
    }

    // A file system extension's mount is named by what it serves.
    #[test]
    fn filesystem_of_a_macos_extension_is_named_by_its_source() {
        let of = apple_filesystem;
        assert_eq!(of("lifs", "exfat://disk4s1"), FilesystemType::ExFat);
        assert_eq!(of("exfat", "/dev/disk4s1"), FilesystemType::ExFat);
        assert_eq!(of("smbfs", "//user@nas/media"), FilesystemType::Smb);
        assert_eq!(
            of("lifs", "/dev/disk4s1"),
            FilesystemType::Unknown("lifs".to_owned())
        );
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn filesystem_numbers_name_what_takes_windows_names() {
        assert_eq!(by_number(0x2011_BAB0), Some(FilesystemType::ExFat));
        assert_eq!(by_number(0x4D44), Some(FilesystemType::Fat));
        assert_eq!(by_number(0x5346_544E), Some(FilesystemType::Ntfs));
        assert_eq!(by_number(0x7366_746E), Some(FilesystemType::Ntfs));
        assert_eq!(by_number(0xFF53_4D42), Some(FilesystemType::Smb));
        assert_eq!(by_number(0xFE53_4D42), Some(FilesystemType::Smb));
        // ext4 and FUSE: the mount table names them.
        assert_eq!(by_number(0xEF53), None);
        assert_eq!(by_number(0x6573_5546), None);
    }

    // The folder itself answers, and one not made yet as its parent does.
    #[test]
    fn filesystem_of_a_folder_not_made_yet_is_its_parents() {
        let root = tempfile::tempdir().unwrap();
        let there = filesystem(root.path());
        assert_ne!(there, FilesystemType::Unknown(String::new()));
        assert_eq!(filesystem(&root.path().join("not/yet/made")), there);
        let rules = name_rules(&Location::local(root.path()));
        assert_eq!(
            rules,
            name_rules(&Location::local(root.path().join("later")))
        );
    }
}
