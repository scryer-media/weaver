// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An object's durable state, as one versioned blob, so a job's tree can be
// rebuilt after a restart without fetching again what it already placed.
// Each kind owns what its blob holds and which versions it reads; the graph
// only carries the blob. A blob never holds key material: an object that
// deciphers keeps what lets it derive its key again from a password the
// owner offers anew, never the key.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::object::{Kind, Object};
use crate::tree::NodeId;

mod sealed;

#[cfg(any(test, feature = "test-support"))]
pub use sealed::sealed_encodes;
pub use sealed::{
    Change, Give, Part, PartsFault, Sealed, Shelf, Take, Taken, decode_parts, encode_parts,
    encode_since,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Facts {
    pub kind: Kind,
    pub version: u16,
    pub bytes: Vec<u8>,
    // The sealed parts `bytes` names, each kept apart so a checkpoint
    // writes again only the ones that changed.
    pub parts: Vec<Part>,
}

impl Facts {
    // The version of an object that keeps no facts yet: nothing restores it,
    // and its owner fetches what it held again.
    pub const UNSUPPORTED: u16 = 0;

    pub fn unsupported(kind: Kind) -> Self {
        Self {
            kind,
            version: Self::UNSUPPORTED,
            bytes: Vec::new(),
            parts: Vec::new(),
        }
    }

    // A state that does not encode is one nothing could restore, so it says
    // so as an unsupported blob rather than failing the checkpoint.
    pub fn of<T: Durable>(kind: Kind, state: &T) -> Self {
        match encode_parts(state) {
            Ok((bytes, parts)) => Self {
                kind,
                version: T::VERSION,
                bytes,
                parts,
            },
            Err(_) => Self::unsupported(kind),
        }
    }

    pub fn read<T: Durable>(&self, kind: Kind) -> Result<T, RestoreError> {
        if self.kind != kind {
            return Err(RestoreError::Kind {
                expected: kind,
                found: self.kind,
            });
        }
        match self.version {
            Self::UNSUPPORTED => return Err(RestoreError::Unsupported { kind }),
            version if version != T::VERSION => {
                return Err(RestoreError::Version { kind, version });
            }
            _ => {}
        }
        let state: T = decode_parts(&self.bytes, &self.parts)
            .map_err(|fault| RestoreError::Decode { kind, fault })?;
        match state.impossible() {
            Some(reason) => Err(RestoreError::Impossible { kind, reason }),
            None => Ok(state),
        }
    }
}

// A state that is its own facts: what it encodes to, at which version, its
// sealed values, and what makes a decoded one impossible.
pub trait Durable: Serialize + DeserializeOwned {
    const VERSION: u16;

    // Each sealed value the state holds, in the order its encoding meets
    // them.
    fn parts(&self, _take: &mut Take) -> Result<(), PartsFault> {
        Ok(())
    }

    // Each sealed value of a decoded state its parts, in the same order.
    fn restore_parts(&mut self, _give: &mut Give) -> Result<(), PartsFault> {
        Ok(())
    }

    fn impossible(&self) -> Option<Impossible> {
        None
    }
}

// How a tree gets its objects back from their facts. Beside `Builder`,
// which makes them new.
pub trait Restore {
    fn restore(&self, facts: &Facts) -> Result<Box<dyn Object>, RestoreError>;
}

// What makes a decoded state one no object could have been in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Impossible {
    #[error("a volume named that is not bound")]
    UnboundVolume,
    #[error("a map no 7z header gives")]
    SevenZipMap,
    #[error("members no map gives")]
    ZipMembers,
    #[error("an overlong text")]
    LongText,
    #[error("a recovery set recorded twice")]
    SetTwice,
    #[error("a refused object that kept its sets")]
    RefusedWithSets,
    #[error("a packet in no volume")]
    PacketOutside,
    #[error("a walk no tar gives")]
    TarWalk,
    #[error("a front longer than a stream keeps")]
    LongFront,
    #[error("more volumes than one job carries")]
    TooManyVolumes,
    #[error("a member bound to a path no set describes")]
    UndescribedPath,
    #[error("a member identified that could not be")]
    Identified,
    #[error("a volume recorded twice")]
    VolumeTwice,
    #[error("kept header bytes that overlap")]
    KeptOverlap,
    #[error("a member piece out of order or in no volume")]
    PieceMisplaced,
    #[error("a member whose data ends past any position")]
    DataPastEnd,
    #[error("kept headers that no longer read as recorded")]
    HeadersDiffer,
}

// What makes a node's record one no tree could have written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecordFault {
    #[error("the record has no root")]
    NoRoot,
    #[error("a node id is not below the next id")]
    NodePastNext,
    #[error("appears twice")]
    Twice,
    #[error("its facts restore another kind")]
    OtherKind,
    #[error("an object without a parent, or a parent without one")]
    ObjectAndParent,
    #[error("a live node has refused its volumes")]
    LiveRefused,
    #[error("a member appears twice")]
    MemberTwice,
    #[error("an undecided member has an owner")]
    UndecidedOwned,
    #[error("a further posting has an owner of its own")]
    CopyOwned,
    #[error("a further posting of a member it does not have")]
    CopyOfNone,
    #[error("a coverage run is empty or inverted")]
    RunEmpty,
    #[error("coverage of a member it does not have")]
    RunOfNone,
    #[error("coverage runs overlap")]
    RunsOverlap,
    #[error("only the root has no parent, and it has no volumes")]
    Parentless,
    #[error("the root has a parent")]
    RootParent,
    #[error("comes before its parent")]
    BeforeParent,
    #[error("its volumes are none or repeat")]
    Volumes,
    #[error("a volume is a member its parent does not have")]
    VolumeOfNone,
    #[error("a window has more than its one volume")]
    WindowVolumes,
    #[error("a member's owner does not bind it")]
    OwnerUnbound,
    #[error("a member is both given up and buried")]
    GivenUpAndBuried,
    #[error("a member was given up by a node not in the record")]
    GivenUpByNone,
    #[error("a lifted member came from no namespace below")]
    LiftFromNone,
}

// Why a restore was refused. The owner refuses the whole restore with the
// reason and fetches again; it never guesses at a state.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RestoreError {
    #[error("{kind} keeps no facts")]
    Unsupported { kind: Kind },
    #[error("{kind} facts are version {version}, which this build does not read")]
    Version { kind: Kind, version: u16 },
    #[error("facts of {found} offered as {expected}")]
    Kind { expected: Kind, found: Kind },
    #[error("{kind} facts do not decode: {fault}")]
    Decode { kind: Kind, fault: PartsFault },
    #[error("{kind} facts describe an impossible state: {reason}")]
    Impossible { kind: Kind, reason: Impossible },
    #[error("tree record node {}: {reason}", node.0)]
    Tree { node: NodeId, reason: RecordFault },
}
