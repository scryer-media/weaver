// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Whether a path lies on a share whose free space answer is known to be
// another disk's.
//
// Docker Desktop on macOS shares a handful of the Mac's top folders with its
// virtual machine and binds every mounted folder out of one of them. Under
// its VirtioFS file sharing a free space question about any such folder is
// answered for the disk holding the shared top folder, which is the Mac's
// main disk, whatever disk the folder itself lies on. Nothing inside the
// container reads the real figure, so the share is told apart by its mount
// record and the operator is told.
//
// The same mount record names the Mac disk a shared folder lies on, under
// VirtioFS and under gRPC FUSE alike: inside the container every shared
// folder reports the share's device id, whichever Mac disk holds it
// ([`super::disk_id`]).
//
// It also gives the mount id a rename question is asked of: two binds of
// one disk are two mounts, and the kernel renames across neither.
//
// The share is read once, when a volume is first seen, beside its label;
// the mount and its Mac disk once for each directory a device is read at,
// and again only when that directory reads another device. Never read for
// a write.
//
// disk-guard: reads the kernel's mount records and where a path
// really lies. Host inspection of this machine, not work on a stored file.

use std::path::{Path, PathBuf};

use super::disk_id::MacDisk;
use weaver_server_base::runtime::system_profile::FilesystemType;

// A share whose free space answer is not the folder's own disk's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostShare {
    // A folder Docker Desktop shares from a Mac with VirtioFS.
    DockerDesktop,
}

// The filesystem Docker Desktop lays over a VirtioFS share to present the
// Mac's files as the container's user. Its free space answer is the Mac's
// main disk's.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
const DOCKER_DESKTOP_VIRTIOFS: &str = "fakeowner";

// The filesystem of Docker Desktop's gRPC FUSE file sharing. Its free space
// answer is the folder's own disk's.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
const DOCKER_DESKTOP_GRPC_FUSE: &str = "fuse.grpcfuse";

// The Mac folder its other disks are mounted under.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
const MAC_VOLUMES: &str = "Volumes";

// The mount a path lies on, as the mount table tells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MountRecord {
    // Its mount id: two paths take a rename between them only on one.
    pub(crate) id: u64,
    // Where it is mounted.
    pub(crate) point: PathBuf,
    // The filesystem the table names.
    pub(crate) kind: FilesystemType,
    // The share whose free space answer is another disk's, when it is one.
    pub(crate) share: Option<HostShare>,
    // The Mac disk behind a Docker Desktop share; `None` for any other
    // mount, and for a share line of no shape known.
    pub(crate) mac: Option<MacDisk>,
}

// The mount `path` lies on, read at the nearest of its ancestors that
// exists. `None` on a platform with no mount table, and when it cannot be
// read.
pub(crate) fn mount_of(path: &Path) -> Option<MountRecord> {
    #[cfg(target_os = "linux")]
    {
        let existing = path.ancestors().find(|at| at.exists())?;
        read_mount(existing)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        None
    }
}

// The mount of the directory `existing`, from the mount table read now.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn read_mount(existing: &Path) -> Option<MountRecord> {
    let existing = std::fs::canonicalize(existing).ok()?;
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    mount_in(&mounts, &existing)
}

// Where the directory `existing`, which the OS gave device `device`, lies:
// on a Docker Desktop share the Mac disk its mount names, anywhere else the
// device. The mount table is read for a directory not seen before and for
// one that reads another device than before; a directory seen on this
// device answers from memory. A table that cannot be read answers the
// device, and is read again on the next ask.
#[cfg(target_os = "linux")]
pub(crate) fn place(existing: &Path, device: u64) -> super::disk_id::Place {
    static PLACES: std::sync::LazyLock<Places> = std::sync::LazyLock::new(Places::default);
    PLACES.place(existing, device, || read_mount(existing))
}

// The directories whose place was read, each with the device it was read
// on. At most `PLACES_HELD`; one more drops one held, which is read again
// when it is next asked after.
#[cfg(any(test, target_os = "linux"))]
#[derive(Debug, Default)]
struct Places {
    held: std::sync::Mutex<std::collections::HashMap<PathBuf, super::disk_id::Place>>,
}

#[cfg(any(test, target_os = "linux"))]
const PLACES_HELD: usize = 1024;

#[cfg(any(test, target_os = "linux"))]
impl Places {
    // `read` reads the directory's mount: `None` when the mount table could
    // not be read, or names no mount for it.
    fn place(
        &self,
        existing: &Path,
        device: u64,
        read: impl FnOnce() -> Option<MountRecord>,
    ) -> super::disk_id::Place {
        use super::disk_id::{DiskId, Place};

        let lock = || {
            self.held
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        if let Some(place) = lock()
            .get(existing)
            .filter(|place| place.device == Some(device))
        {
            return place.clone();
        }
        let Some(mount) = read() else {
            return Place::on_device(device);
        };
        let place = Place {
            disk: mount.mac.map_or(DiskId::Device(device), DiskId::Mac),
            device: Some(device),
            mount: Some(mount.id),
        };
        let mut held = lock();
        if !held.contains_key(existing)
            && held.len() >= PLACES_HELD
            && let Some(dropped) = held.keys().next().cloned()
        {
            held.remove(&dropped);
        }
        held.insert(existing.to_path_buf(), place.clone());
        place
    }
}

// The mount `path` lies on, from the text of `/proc/self/mountinfo`: the
// mount with the longest mount point holding the path, and the last of
// those, as a later mount covers an earlier one.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
fn mount_in(mounts: &str, path: &Path) -> Option<MountRecord> {
    let mut best: Option<(usize, u64, &str, &str, &str, String)> = None;
    for line in mounts.lines() {
        // `id parent major:minor root mount-point options... - type source
        // options`.
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let mut fields = left.split(' ');
        let Some(Ok(id)) = fields.next().map(str::parse::<u64>) else {
            continue;
        };
        let (Some(root), Some(point)) = (fields.nth(2), fields.next()) else {
            continue;
        };
        let mut kinds = right.split(' ');
        let (Some(kind), source) = (kinds.next(), kinds.next().unwrap_or("")) else {
            continue;
        };
        let point = unescaped(point);
        if !path.starts_with(&point) {
            continue;
        }
        if best
            .as_ref()
            .is_none_or(|(length, ..)| point.len() >= *length)
        {
            best = Some((point.len(), id, kind, root, source, point));
        }
    }
    let (_, id, kind, root, source, point) = best?;
    Some(MountRecord {
        id,
        point: PathBuf::from(point),
        kind: FilesystemType::named(kind),
        share: (kind == DOCKER_DESKTOP_VIRTIOFS).then_some(HostShare::DockerDesktop),
        mac: mac_disk(kind, &unescaped(root), &unescaped(source)),
    })
}

// The Mac disk a Docker Desktop share's mount holds, from its filesystem
// type, its root and its source. gRPC FUSE mounts the Mac folder itself:
// a root under `/Volumes/<name>` is that disk, any other the main disk.
// VirtioFS mounts a folder of a shared top folder: one shared from
// `/Volumes` holds the disk its root's first name names, one shared from
// elsewhere the main disk. `None` for any other mount, and for a share
// line that fits neither shape.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
fn mac_disk(kind: &str, root: &str, source: &str) -> Option<MacDisk> {
    let first_name = |path: &Path| match path.components().next() {
        Some(std::path::Component::Normal(name)) => {
            Some(MacDisk::Volume(name.to_string_lossy().into()))
        }
        _ => None,
    };
    match kind {
        DOCKER_DESKTOP_GRPC_FUSE => {
            match Path::new(root).strip_prefix(Path::new("/").join(MAC_VOLUMES)) {
                Ok(under) => first_name(under),
                Err(_) => Some(MacDisk::Main),
            }
        }
        DOCKER_DESKTOP_VIRTIOFS if Path::new(source).ends_with(MAC_VOLUMES) => {
            first_name(Path::new(root).strip_prefix("/").ok()?)
        }
        DOCKER_DESKTOP_VIRTIOFS => Some(MacDisk::Main),
        _ => None,
    }
}

// The share of the mount `path` lies on, from the mount table's text.
#[cfg(test)]
fn share_in(mounts: &str, path: &Path) -> Option<HostShare> {
    mount_in(mounts, path)?.share
}

// A mount point as it is on disk: the kernel writes a space, a tab, a line
// feed and a backslash as a backslash and three octal digits.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
fn unescaped(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let octal = bytes
            .get(at + 1..at + 4)
            .filter(|_| bytes[at] == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                out.push(byte);
                at += 4;
            }
            None => {
                out.push(bytes[at]);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    // The mounts of a container on Docker Desktop for Mac with VirtioFS
    // file sharing: two folders bound from the Mac, a named volume, and the
    // container's own root.
    const DOCKER_DESKTOP: &str = "\
1570 1211 0:153 / / rw,relatime master:400 - overlay overlay rw,lowerdir=/l,upperdir=/u,workdir=/w
1571 1570 0:156 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw
1580 1570 0:48 /host-share/weaver /config rw,relatime - fakeowner /run/host_mark/Users rw,fakeowner
1581 1570 0:49 /Media\\040Disk/staging /staging rw,relatime - fakeowner /run/host_mark/Volumes rw,fakeowner
1582 1570 254:1 /docker/volumes/data/_data /data rw,relatime master:9 - ext4 /dev/vda1 rw,discard
1583 1570 0:49 /Media\\040Disk/My\\040Shows /media/My\\040Shows rw,relatime - fakeowner /run/host_mark/Volumes rw,fakeowner
";

    // A folder bound from the Mac is named, at the bind and below it.
    #[test]
    fn a_folder_docker_desktop_shares_is_named() {
        for path in [
            "/config",
            "/staging",
            "/staging/job/part",
            "/media/My Shows/a",
        ] {
            assert_eq!(
                share_in(DOCKER_DESKTOP, Path::new(path)),
                Some(HostShare::DockerDesktop),
                "{path}"
            );
        }
    }

    // A named volume and the container's own root answer for themselves.
    #[test]
    fn a_volume_of_the_machine_itself_is_not_a_share() {
        for path in [
            "/data",
            "/data/job",
            "/",
            "/var/lib",
            "/configured",
            "/media",
        ] {
            assert_eq!(share_in(DOCKER_DESKTOP, Path::new(path)), None, "{path}");
        }
    }

    // Docker Desktop's other file sharing kinds, and the shares of other
    // runtimes, answer for the folder's own disk and are left alone.
    #[test]
    fn a_share_of_another_kind_is_not_named() {
        const OTHERS: &str = "\
20 1 0:20 / / rw - overlay overlay rw
21 20 0:40 /host-share /grpc rw,relatime - fuse.grpcfuse grpcfuse rw,user_id=0,group_id=0
22 20 0:41 / /podman rw,relatime - virtiofs a2a0ee2c717462feb1de2f5afd59de5fd2d8 rw
23 20 0:42 / /vmm rw,relatime - virtiofs host rw,ignore_atime,no_xattr
24 20 0:43 / /nas rw,relatime - nfs4 nas:/pool rw,vers=4.2
";
        for path in ["/grpc", "/podman/a", "/vmm", "/nas/downloads"] {
            assert_eq!(share_in(OTHERS, Path::new(path)), None, "{path}");
        }
    }

    // A mount laid over a share covers it: the last mount at a point is the
    // one a path there lies on.
    #[test]
    fn the_last_mount_at_a_point_is_the_one_read() {
        const COVERED: &str = "\
30 1 0:20 / / rw - overlay overlay rw
31 30 0:48 /a /config rw - fakeowner /run/host_mark/Users rw
32 31 254:1 /b /config rw - ext4 /dev/vda1 rw
";
        assert_eq!(share_in(COVERED, Path::new("/config/db")), None);
        const UNDER: &str = "\
30 1 0:20 / / rw - overlay overlay rw
32 30 254:1 /b /config rw - ext4 /dev/vda1 rw
31 32 0:48 /a /config/media rw - fakeowner /run/host_mark/Users rw
";
        assert_eq!(
            share_in(UNDER, Path::new("/config/media/x")),
            Some(HostShare::DockerDesktop)
        );
        assert_eq!(share_in(UNDER, Path::new("/config/db")), None);
    }

    // Lines that are not mount records are passed over, and no mounts at
    // all name nothing.
    #[test]
    fn text_that_is_not_a_mount_record_names_nothing() {
        assert_eq!(share_in("", Path::new("/config")), None);
        assert_eq!(
            share_in("garbage\n1 2 3\n - \n", Path::new("/config")),
            None
        );
    }

    // The mounts of a container on Docker Desktop for Mac with gRPC FUSE
    // file sharing: a folder of the Mac's main disk and two other disks,
    // every one on one device.
    const GRPC_FUSE: &str = "\
107 90 0:120 / / rw,relatime - overlay overlay rw,lowerdir=/l,upperdir=/u,workdir=/w
116 107 0:44 /private/tmp/probe/main /config rw,nosuid,nodev,relatime - fuse.grpcfuse grpcfuse rw,user_id=0,group_id=0,allow_other,max_read=1048576
117 107 0:44 /Volumes/diskb /other rw,nosuid,nodev,relatime - fuse.grpcfuse grpcfuse rw,user_id=0,group_id=0,allow_other,max_read=1048576
119 107 0:44 /Volumes/diska /staging rw,nosuid,nodev,relatime - fuse.grpcfuse grpcfuse rw,user_id=0,group_id=0,allow_other,max_read=1048576
120 107 0:44 /Volumes/Media\\040Disk/shows /media/My\\040Shows rw,relatime - fuse.grpcfuse grpcfuse rw,user_id=0,group_id=0
";

    // The same under VirtioFS file sharing, with a second folder of the
    // main disk shared from another top folder, on another device.
    const VIRTIOFS: &str = "\
135 120 0:130 / / rw,relatime - overlay overlay rw,lowerdir=/l,upperdir=/u,workdir=/w
144 135 0:51 /tmp/probe/main /config rw,nosuid,nodev,relatime - fakeowner /run/host_mark/private rw,fakeowner
145 135 0:48 /diskb /other rw,nosuid,nodev,relatime - fakeowner /run/host_mark/Volumes rw,fakeowner
147 135 0:48 /diska /staging rw,nosuid,nodev,relatime - fakeowner /run/host_mark/Volumes rw,fakeowner
148 135 0:52 /probe/library /library rw,nosuid,nodev,relatime - fakeowner /run/host_mark/Users rw,fakeowner
149 135 0:48 /Media\\040Disk/shows /media/My\\040Shows rw,relatime - fakeowner /run/host_mark/Volumes rw,fakeowner
";

    // A plain Linux host: an overlay root and two ext4 disks.
    const ORDINARY: &str = "\
20 1 0:20 / / rw - overlay overlay rw
21 20 8:1 / /data rw,relatime - ext4 /dev/sda1 rw
22 20 8:17 / /downloads rw,relatime - ext4 /dev/sdb1 rw
";

    fn mac(mounts: &str, path: &str) -> Option<MacDisk> {
        mount_in(mounts, Path::new(path)).and_then(|mount| mount.mac)
    }

    fn volume(name: &str) -> Option<MacDisk> {
        Some(MacDisk::Volume(name.into()))
    }

    // Each shared folder names its Mac disk, under either file sharing:
    // two disks apart, though they read one device.
    #[test]
    fn a_shared_folder_names_its_mac_disk() {
        for mounts in [GRPC_FUSE, VIRTIOFS] {
            assert_eq!(mac(mounts, "/config"), Some(MacDisk::Main));
            assert_eq!(mac(mounts, "/config/db/weaver.db"), Some(MacDisk::Main));
            assert_eq!(mac(mounts, "/other"), volume("diskb"));
            assert_eq!(mac(mounts, "/staging/job/part"), volume("diska"));
            assert_ne!(mac(mounts, "/other"), mac(mounts, "/staging"));
            // A name with a space, at a mount point with one.
            assert_eq!(mac(mounts, "/media/My Shows/a"), volume("Media Disk"));
            // The container's own root is no Mac disk.
            assert_eq!(mac(mounts, "/var/lib"), None);
        }
        // Two top folders of the main disk, on two devices, are one disk.
        assert_eq!(mac(VIRTIOFS, "/library/a"), Some(MacDisk::Main));
        assert_eq!(mac(VIRTIOFS, "/library/a"), mac(VIRTIOFS, "/config"));
    }

    // Only the VirtioFS share answers another disk's free space.
    #[test]
    fn only_a_virtiofs_share_answers_another_disks_space() {
        assert_eq!(
            share_in(VIRTIOFS, Path::new("/staging")),
            Some(HostShare::DockerDesktop)
        );
        assert_eq!(share_in(GRPC_FUSE, Path::new("/staging")), None);
    }

    // A plain host names no Mac disk, so its disks are its devices.
    #[test]
    fn an_ordinary_mount_names_no_mac_disk() {
        for path in ["/", "/data/job", "/downloads", "/srv"] {
            let mount = mount_in(ORDINARY, Path::new(path)).expect("a mount");
            assert_eq!(mount.mac, None, "{path}");
            assert_eq!(mount.share, None, "{path}");
        }
    }

    // A share line of no known shape names no Mac disk: the folder is told
    // by its device, as before.
    #[test]
    fn a_share_of_no_known_shape_names_no_mac_disk() {
        const ODD: &str = "\
30 1 0:20 / / rw - overlay overlay rw
31 30 0:44 /Volumes /volumes rw - fuse.grpcfuse grpcfuse rw
32 30 0:48 / /all rw - fakeowner /run/host_mark/Volumes rw,fakeowner
";
        assert_eq!(mac(ODD, "/volumes/diska"), None);
        assert_eq!(mac(ODD, "/all/diska"), None);
        assert_eq!(mac("", "/config"), None);
    }

    // A directory's place is read once for each device it is seen on: a
    // directory seen before answers from memory, one that reads another
    // device is read again, and a mount table that could not be read is
    // not kept.
    #[test]
    fn a_place_is_read_once_for_each_directory_and_device() {
        use std::cell::Cell;

        use super::super::disk_id::{DiskId, Place};

        let places = Places::default();
        let reads = Cell::new(0);
        let read = |mount: Option<(u64, Option<MacDisk>)>| {
            let reads = &reads;
            move || {
                reads.set(reads.get() + 1);
                mount.map(|(id, mac)| MountRecord {
                    id,
                    point: PathBuf::from("/"),
                    kind: FilesystemType::Ext4,
                    share: None,
                    mac,
                })
            }
        };
        let staging = Path::new("/staging");
        let other = Path::new("/other");
        let main = Path::new("/config");

        let found = places.place(staging, 44, read(Some((119, volume("diska")))));
        assert_eq!(found.disk, DiskId::Mac(MacDisk::Volume("diska".into())));
        assert_eq!((found.device, found.mount), (Some(44), Some(119)));
        let again = places.place(staging, 44, read(Some((7, volume("elsewhere")))));
        assert_eq!(again, found, "from memory");
        assert_eq!(reads.get(), 1);
        let beside = places.place(other, 44, read(Some((117, volume("diskb")))));
        assert_ne!(beside.disk, found.disk, "two disks on one device");
        let ordinary = places.place(Path::new("/data"), 7, read(Some((21, None))));
        assert_eq!(ordinary.disk, DiskId::Device(7));
        assert_eq!(ordinary.mount, Some(21));
        assert_eq!(reads.get(), 3);

        // Another device at a directory seen before is read again.
        let remounted = places.place(staging, 45, read(Some((130, None))));
        assert_eq!(remounted.disk, DiskId::Device(45));
        assert_eq!(reads.get(), 4);

        // An unreadable table answers the device and keeps nothing.
        assert_eq!(places.place(main, 49, read(None)), Place::on_device(49));
        let read_later = places.place(main, 49, read(Some((116, Some(MacDisk::Main)))));
        assert_eq!(read_later.disk, DiskId::Mac(MacDisk::Main));
        assert_eq!(reads.get(), 6);
    }

    // Each path's mount id is the mount it lies on: two binds of one disk
    // are two mounts, and a path below a bind is on the bind's.
    #[test]
    fn a_path_is_on_the_mount_it_lies_under() {
        let id = |mounts: &str, path: &str| mount_in(mounts, Path::new(path)).map(|mount| mount.id);
        assert_eq!(id(GRPC_FUSE, "/staging/job"), Some(119));
        assert_eq!(id(GRPC_FUSE, "/other"), Some(117));
        assert_eq!(id(VIRTIOFS, "/staging/job"), Some(147));
        assert_eq!(id(VIRTIOFS, "/other/a"), Some(145));
        assert_eq!(id(ORDINARY, "/data/job"), Some(21));
        assert_eq!(id(ORDINARY, "/srv"), Some(20));
        const TWO_BINDS: &str = "\
20 1 0:20 / / rw - overlay overlay rw
40 20 8:1 /media/incomplete /incomplete rw,relatime - ext4 /dev/sda1 rw
41 20 8:1 /media/complete /complete rw,relatime - ext4 /dev/sda1 rw
";
        assert_ne!(
            id(TWO_BINDS, "/incomplete/job"),
            id(TWO_BINDS, "/complete/tv")
        );
        assert_eq!(
            id(TWO_BINDS, "/complete/tv"),
            id(TWO_BINDS, "/complete/movies")
        );
        // A line whose id is not a number is passed over.
        assert_eq!(id("x 1 0:1 / /a rw - ext4 /dev/sda1 rw\n", "/a"), None);
    }

    #[test]
    fn a_mount_point_is_read_as_it_is_on_disk() {
        assert_eq!(unescaped("/media/My\\040Shows"), "/media/My Shows");
        assert_eq!(unescaped("/a\\134b"), "/a\\b");
        assert_eq!(unescaped("/plain"), "/plain");
        assert_eq!(unescaped("/odd\\04"), "/odd\\04");
        assert_eq!(unescaped("/odd\\9zz"), "/odd\\9zz");
    }
}
