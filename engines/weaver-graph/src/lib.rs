// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Weaver's engine: one tree per job.
//
// At the top is a root source that fetches bytes from outside. It feeds a
// namespace, which is a list of members. A member is a leaf, whose bytes go
// to a file, or is owned by an object that understands one format and
// produces a namespace of its own. The tree goes as deep as the archives do.
//
// Every object has the same two faces and knows nothing about any format but
// its own:
//
//   ask up      `Seek`: "I want this range of this volume ahead of the normal
//               order", answered `Moved`, `Lost`, `Unseekable` or `Unlocated`.
//   receive     `Delivery`: bytes of a volume at an offset, with a provenance,
//               answered with what they turned out to be (`Emit`).
//
// Recovery objects (PAR2, PAR3, an archive's own recovery record) live in a
// namespace and repair the members beside them through the same two faces.
//
// This crate is the format-blind part: the interfaces, the tree that wires
// them, the namespace, the name ledger, the holds accountant, the slots and
// the sniffer. It must never learn a format's layout. Nothing here names a
// header field, an article or a piece. The one exception is the sniffer,
// which knows magic bytes and file types, and only those, so that it can
// say which object a member belongs to, and its sibling the table of file
// types people open, so that a delivery can say whether a whole file is one.

pub mod deliver;
pub mod engine;
pub mod evidence;
pub mod facts;
pub mod holds;
pub mod known;
pub mod marks;
pub mod member;
pub mod names;
pub mod object;
pub mod records;
pub mod recovery;
pub mod seek;
pub mod slots;
pub mod sniff;
pub mod spans;
pub mod tree;
pub mod volume;
pub mod window;
mod wire;

pub use deliver::{Delivery, Emit, Handed, Posted, Provenance, RecoveryKind, Why};
pub use engine::{Budget, Engine, Extraction, Lost, Pool, Sink, Storage, Volumes};
pub use evidence::{Algorithm, Digest, Evidence, Evidenced};
#[cfg(any(test, feature = "test-support"))]
pub use facts::sealed_encodes;
pub use facts::{
    Change, Durable, Facts, Give, Impossible, Part, PartsFault, RecordFault, Restore, RestoreError,
    Sealed, Shelf, Take, Taken, decode_parts, encode_parts, encode_since,
};
pub use known::known_type;
pub use marks::{Marked, Marks};
pub use member::{Coverage, Member, MemberId, Namespace, Run};
pub use names::{NameLedger, NameRules};
pub use object::{
    Beside, Carried, Claim, Clean, Extent, Kind, Located, Object, ObjectId, Placement,
    PlacementMoves, Placements, Posting, Standing, WANTS_MOST,
};
pub use records::{
    CoverageRecord, CryptRecord, EnvelopeRecord, LiftRecord, MemberRecord, NodeRecord, NodeState,
    TreeRecord,
};
pub use recovery::{Hashed, Hashing, Recovery, Segment, SliceVerdict};
pub use seek::{Pull, Purpose, Seek, SeekUp, Weight, When};
pub use sniff::{
    HEAD_VERDICT_BYTES, Listed, Sniff, VERDICT_BYTES, listed, names_recovery, par2_index, signed,
    signs_a_head, sniff,
};
pub use spans::Spans;
pub use tree::{
    AGAIN_PIECE, Builder, Disclaim, Effect, LentWaits, NeverOpen, NodeId, Rewalk, Took, Tree,
};
pub use volume::{ByteRange, VolumeIndex};
pub use window::{WindowLender, WindowMemory};
