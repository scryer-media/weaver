// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::{Deserialize, Serialize};

// Detected system capabilities, computed once at startup.
//
// Used by the adaptive runtime tuner to pick initial parameters and
// by the scheduler to set concurrency limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemProfile {
    pub cpu: CpuProfile,
    pub memory: MemoryProfile,
    pub disk: DiskProfile,
}

// CPU capabilities.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CpuProfile {
    // Physical core count (for CPU-bound thread pools).
    pub physical_cores: usize,
    // Logical core count (including hyperthreads).
    pub logical_cores: usize,
    // SIMD instruction set support.
    pub simd: SimdSupport,
    // Fractional CPU limit from cgroup (containers).
    pub cgroup_limit: Option<f64>,
}

// SIMD instruction set availability.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SimdSupport {
    pub sse42: bool,
    pub avx2: bool,
    pub avx512: bool,
    pub neon: bool,
}

// Memory capabilities.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryProfile {
    // Total system RAM in bytes.
    pub total_bytes: u64,
    // Available (free + reclaimable) RAM in bytes.
    pub available_bytes: u64,
    // Memory limit from cgroup (containers).
    pub cgroup_limit: Option<u64>,
    // The machine's memory could not be read, so the sizes above are a
    // default. Whatever must hold to the machine's real memory has none.
    #[serde(default)]
    pub guessed: bool,
}

// Disk/storage capabilities for the working directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiskProfile {
    // Detected storage class.
    pub storage_class: StorageClass,
    // Detected filesystem type.
    pub filesystem: FilesystemType,
    // Write throughput in MB/s of the volume the working directory is on,
    // from that volume's live write rate. Zero until measured.
    pub sequential_write_mbps: f64,
    // Random 4K read IOPS (from startup benchmark).
    pub random_read_iops: f64,
    // Whether temp dir and final output dir are on the same filesystem.
    pub same_filesystem: bool,
}

// Storage medium classification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageClass {
    Ssd,
    Hdd,
    Network,
    Unknown,
}

// Filesystem type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilesystemType {
    Ext4,
    Xfs,
    Zfs,
    Btrfs,
    Apfs,
    Ntfs,
    Nfs,
    Smb,
    ExFat,
    Fat,
    // A filesystem a helper program serves from a block device, of a kind
    // the mount table does not name.
    FuseBlock,
    // Any other, by the name the mount gives it, for display only.
    Unknown(String),
}

impl FilesystemType {
    // The filesystem a mount or a volume names `name`, in any case. The
    // whole name is matched, never a part of it: `fuse.unionfs` is no NFS.
    // A helper program's mount names what it serves after its own kind
    // (`fuseblk.ntfs-3g`).
    pub fn named(name: &str) -> Self {
        let lower = name.to_ascii_lowercase();
        let served = lower
            .strip_prefix("fuseblk.")
            .or_else(|| lower.strip_prefix("fuse."))
            .unwrap_or(&lower);
        match served {
            "apfs" => Self::Apfs,
            "ext4" => Self::Ext4,
            "xfs" => Self::Xfs,
            "zfs" => Self::Zfs,
            "btrfs" => Self::Btrfs,
            "ntfs" | "ntfs3" | "ntfs-3g" => Self::Ntfs,
            "nfs" | "nfs3" | "nfs4" => Self::Nfs,
            "smb" | "smb2" | "smb3" | "smbfs" | "cifs" => Self::Smb,
            "exfat" => Self::ExFat,
            "fat" | "fat12" | "fat16" | "fat32" | "msdos" | "vfat" => Self::Fat,
            "fuseblk" => Self::FuseBlock,
            _ => Self::Unknown(name.to_owned()),
        }
    }

    // What the system report calls it.
    pub fn label(&self) -> &str {
        match self {
            Self::Ext4 => "ext4",
            Self::Xfs => "XFS",
            Self::Zfs => "ZFS",
            Self::Btrfs => "Btrfs",
            Self::Apfs => "APFS",
            Self::Ntfs => "NTFS",
            Self::Nfs => "NFS",
            Self::Smb => "SMB",
            Self::ExFat => "exFAT",
            Self::Fat => "FAT",
            Self::FuseBlock => "fuseblk",
            Self::Unknown(name) if name.is_empty() => "Unknown",
            Self::Unknown(name) => name,
        }
    }
}

#[cfg(test)]
mod tests;
