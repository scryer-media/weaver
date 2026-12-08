// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The pure parts of a posting job: how files split into articles, how the
// PAR2 set is sized, the names and ids each article goes out under, the
// whole-file hashes folded from per-part work, and which parts are done.
// Nothing here does I/O, reads a clock or draws randomness.

pub mod collector;
pub mod delivered;
pub mod geometry;
pub mod identity;
pub mod par2_sizing;

pub use collector::{CollectorError, FileHashCollector, FileHashes, hash_part};
pub use delivered::{DeliveredDecodeError, DeliveredParts};
pub use geometry::{
    DEFAULT_ARTICLE_BYTES, FileParts, GeometryError, MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES,
};
pub use identity::{ArticleIdentity, FileRef, IdentityPlan, JobSeed, Obfuscation};
pub use par2_sizing::{
    MAX_INPUT_BLOCKS, Par2Shape, Par2SizingError, TARGET_INPUT_BLOCKS, par2_shape, recovery_blocks,
};
