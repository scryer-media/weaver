// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The pieces a live peer has.

use std::ops::Range;

use crate::type_aliases::{BF, BS};

/// What a peer has of the torrent, as it told us. A peer that has every
/// piece or none costs a word, whatever the torrent holds, and so does going
/// from one to the other: only a peer that has some of the pieces has them
/// mapped (libtorrent `peer_connection::m_have_all`, and
/// `piece_picker::inc_refcount_all` for how a seed is counted). `M` is what
/// goes with a map: its bytes, for a reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pieces<M> {
    /// Its first message, which tells, has not come (libtorrent
    /// `m_bitfield_received`).
    Untold,
    Nothing,
    /// Counted once by the availability, as a seed.
    Everything,
    /// Counted piece by piece, or by the pieces it lacks when it had every
    /// one ([`Counting`]).
    Map(M),
}

/// The pieces of one peer: what it told us, and a bit for each piece kept
/// ready beside it, so that a walk over many pieces does the same for every
/// peer. A peer that has everything or nothing answers them all from one
/// shared byte. Both are set together, by [`Self::kept`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PeerPieces {
    told: Pieces<Counted>,
    bits: Bits,
    // What of a piece's byte index counts: all of it for a map, none for the
    // one byte.
    mask: usize,
}

static ALL: [u8; 1] = [0xff];
static NONE: [u8; 1] = [0];

// Each is a slice and nothing more, so reading either is the same two loads.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Bits {
    Shared(&'static [u8]),
    Own(PieceMap),
}

/// A bit per piece, padded to whole bytes, as BITFIELD carries them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PieceMap(Box<[u8]>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Counted {
    // How many pieces are mapped.
    held: usize,
    // How many of them are everything: the torrent's total, or more than
    // there are for a peer that had every piece and lost one. That one stays
    // mapped, and counted by the pieces it lacks, if the piece comes back.
    whole: usize,
}

// More pieces than a torrent has.
const NEVER_WHOLE: usize = usize::MAX;

impl PieceMap {
    fn empty(total: usize) -> Self {
        Self(vec![0; total.div_ceil(8)].into_boxed_slice())
    }

    pub fn bits(&self) -> &BS {
        BS::from_slice(&self.0)
    }

    fn bits_mut(&mut self) -> &mut BS {
        BS::from_slice_mut(&mut self.0)
    }
}

/// How the availability counts a peer's pieces.
pub(crate) enum Counting<'a> {
    /// It has none.
    Nothing,
    /// Once, as one that has every piece.
    Seed,
    /// Once, as one that has every piece but those its map lacks: it had
    /// every one and lost some, `held` of them left.
    Lacking { map: &'a BS, held: usize },
    /// Piece by piece.
    Each(&'a BS),
}

/// What a HAVE changed.
pub(crate) enum Gained {
    /// The peer had the piece.
    Known,
    One,
    /// It was the last piece the peer lacked: the map it had, the piece
    /// among it, and it has everything now.
    Last(PieceMap),
}

/// What a DONT_HAVE changed.
pub(crate) enum Lost<'a> {
    /// The peer did not have the piece.
    Unknown,
    One,
    /// The peer had everything: what it has now.
    First(&'a BS),
}

impl Default for PeerPieces {
    fn default() -> Self {
        Self::kept(Pieces::Untold)
    }
}

impl PeerPieces {
    fn kept(pieces: Pieces<(PieceMap, Counted)>) -> Self {
        let (told, bits, mask) = match pieces {
            Pieces::Untold => (Pieces::Untold, Bits::Shared(&NONE), 0),
            Pieces::Nothing => (Pieces::Nothing, Bits::Shared(&NONE), 0),
            Pieces::Everything => (Pieces::Everything, Bits::Shared(&ALL), 0),
            Pieces::Map((map, counted)) => (Pieces::Map(counted), Bits::Own(map), usize::MAX),
        };
        Self { told, bits, mask }
    }

    /// What a bitfield of `total` pieces, padding clear, says.
    pub fn of(bits: BF, total: usize) -> Self {
        Self::kept(match bits.count_ones() {
            0 => Pieces::Nothing,
            held if held == total => Pieces::Everything,
            held => Pieces::Map((
                PieceMap(bits.into_boxed_slice()),
                Counted { held, whole: total },
            )),
        })
    }

    /// Everything, or nothing.
    pub fn all_or_none(all: bool) -> Self {
        Self::kept(if all {
            Pieces::Everything
        } else {
            Pieces::Nothing
        })
    }

    /// What the peer has, for one who treats a peer that has everything, or
    /// nothing, apart.
    pub fn claim(&self) -> Pieces<&[u8]> {
        match self.told {
            Pieces::Untold => Pieces::Untold,
            Pieces::Nothing => Pieces::Nothing,
            Pieces::Everything => Pieces::Everything,
            Pieces::Map(_) => Pieces::Map(self.bytes()),
        }
    }

    /// How the availability counts what the peer has.
    pub fn counting(&self) -> Counting<'_> {
        match self.told {
            Pieces::Untold | Pieces::Nothing => Counting::Nothing,
            Pieces::Everything => Counting::Seed,
            Pieces::Map(Counted {
                held,
                whole: NEVER_WHOLE,
            }) => Counting::Lacking {
                map: BS::from_slice(self.bytes()),
                held,
            },
            Pieces::Map(_) => Counting::Each(BS::from_slice(self.bytes())),
        }
    }

    pub fn told(&self) -> bool {
        match self.told {
            Pieces::Untold => false,
            Pieces::Nothing | Pieces::Everything | Pieces::Map(_) => true,
        }
    }

    #[inline]
    fn bytes(&self) -> &[u8] {
        match &self.bits {
            Bits::Shared(one) => one,
            Bits::Own(map) => &map.0,
        }
    }

    /// Whether the peer has `piece`, one of the torrent's.
    #[inline]
    pub fn has(&self, piece: usize) -> bool {
        self.bytes()
            .get((piece / 8) & self.mask)
            .is_some_and(|byte| byte & (0x80 >> (piece % 8)) != 0)
    }

    /// Whether the peer has one of `pieces`, of the torrent's `total`.
    pub fn has_any(&self, pieces: Range<u32>, total: usize) -> bool {
        let start = (pieces.start as usize).min(total);
        let end = (pieces.end as usize).min(total);
        start < end
            && match self.claim() {
                Pieces::Map(bytes) => BS::from_slice(bytes)[start..end].any(),
                Pieces::Everything => true,
                Pieces::Untold | Pieces::Nothing => false,
            }
    }

    /// Whether the peer has any piece.
    pub fn any(&self) -> bool {
        match self.told {
            Pieces::Map(map) => map.held > 0,
            Pieces::Everything => true,
            Pieces::Untold | Pieces::Nothing => false,
        }
    }

    /// How many of the torrent's `total` pieces the peer has.
    pub fn held(&self, total: usize) -> usize {
        match self.told {
            Pieces::Untold | Pieces::Nothing => 0,
            Pieces::Everything => total,
            Pieces::Map(map) => map.held,
        }
    }

    /// The peer has `piece`, of the torrent's `total`.
    pub fn gain(&mut self, piece: usize, total: usize) -> Gained {
        match self.told {
            Pieces::Map(_) => {}
            Pieces::Everything => return Gained::Known,
            Pieces::Untold | Pieces::Nothing => {
                let counted = Counted {
                    held: 0,
                    whole: total,
                };
                *self = Self::kept(Pieces::Map((PieceMap::empty(total), counted)));
            }
        }
        let (Pieces::Map(counted), Bits::Own(map)) = (&mut self.told, &mut self.bits) else {
            return Gained::Known;
        };
        if map.bits_mut().replace(piece, true) {
            return Gained::Known;
        }
        counted.held += 1;
        if counted.held != counted.whole {
            return Gained::One;
        }
        match std::mem::replace(self, Self::kept(Pieces::Everything)).bits {
            Bits::Own(map) => Gained::Last(map),
            Bits::Shared(_) => Gained::Known,
        }
    }

    /// The peer has `piece`, of the torrent's `total`, no longer.
    pub fn lose(&mut self, piece: usize, total: usize) -> Lost<'_> {
        match self.told {
            Pieces::Map(_) => {
                let (Pieces::Map(counted), Bits::Own(map)) = (&mut self.told, &mut self.bits)
                else {
                    return Lost::Unknown;
                };
                if !map.bits_mut().replace(piece, false) {
                    return Lost::Unknown;
                }
                counted.held -= 1;
                Lost::One
            }
            Pieces::Untold | Pieces::Nothing => Lost::Unknown,
            Pieces::Everything => {
                let mut map = PieceMap::empty(total);
                map.bits_mut()[..total].fill(true);
                map.bits_mut().set(piece, false);
                let counted = Counted {
                    held: total - 1,
                    whole: NEVER_WHOLE,
                };
                *self = Self::kept(Pieces::Map((map, counted)));
                Lost::First(BS::from_slice(self.bytes()))
            }
        }
    }

    /// As a BITFIELD of `total` pieces.
    #[cfg(test)]
    pub fn bitfield(&self, total: usize) -> BF {
        let mut bits = BF::from_boxed_slice(PieceMap::empty(total).0);
        for piece in 0..total {
            bits.set(piece, self.has(piece));
        }
        bits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zeroed(total: usize) -> BF {
        BF::from_boxed_slice(vec![0; total.div_ceil(8)].into_boxed_slice())
    }

    // Over seeded peers, each told of by a bitfield, a claim, a HAVE or a
    // DONT_HAVE: what it has is what a flag a piece says, and a peer that
    // has everything or nothing is kept as that, unless it lost a piece.
    #[test]
    fn a_peer_has_what_a_flag_a_piece_says() {
        let mut state = 0x3c6e_f372_fe94_f82bu64;
        let mut rng = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 16) as usize
        };
        for _ in 0..200 {
            let total = 1 + rng() % 40;
            let mut pieces = PeerPieces::default();
            assert!(!pieces.told() && pieces.held(total) == 0);
            let mut flags = vec![false; total];
            for _ in 0..60 {
                let piece = rng() % total;
                match rng() % 8 {
                    0 => {
                        let of_eight = rng() % 9;
                        flags.fill_with(|| rng() % 8 < of_eight);
                        let mut bits = zeroed(total);
                        for (piece, has) in flags.iter().enumerate() {
                            bits.set(piece, *has);
                        }
                        pieces = PeerPieces::of(bits, total);
                    }
                    1 => {
                        let all = rng() % 2 == 0;
                        flags.fill(all);
                        pieces = PeerPieces::all_or_none(all);
                    }
                    2..5 => {
                        let whole = match pieces.gain(piece, total) {
                            Gained::Known => {
                                assert!(flags[piece]);
                                false
                            }
                            Gained::One => {
                                assert!(!flags[piece]);
                                false
                            }
                            Gained::Last(map) => {
                                assert_eq!(map.bits().count_ones(), total);
                                true
                            }
                        };
                        flags[piece] = true;
                        assert_eq!(whole, whole && pieces.claim() == Pieces::Everything);
                    }
                    _ => {
                        match pieces.lose(piece, total) {
                            Lost::Unknown => assert!(!flags[piece]),
                            Lost::One => assert!(flags[piece]),
                            Lost::First(left) => {
                                assert_eq!(left.count_ones(), total - 1);
                            }
                        }
                        flags[piece] = false;
                    }
                }
                let held = flags.iter().filter(|has| **has).count();
                assert_eq!(pieces.held(total), held);
                assert_eq!(pieces.any(), held > 0);
                assert!((0..total).all(|piece| pieces.has(piece) == flags[piece]));
                let start = rng() % (total + 4);
                let end = start + rng() % 20;
                let each = (start..end).any(|piece| flags.get(piece).is_some_and(|has| *has));
                let range = u32::try_from(start).unwrap()..u32::try_from(end).unwrap();
                assert_eq!(
                    pieces.has_any(range, total),
                    each,
                    "{start}..{end} of {total}"
                );
            }
        }
    }

    #[test]
    fn all_or_none_said_by_a_bitfield_keeps_no_map() {
        let bits = |byte: u8| BF::from_boxed_slice(vec![byte].into_boxed_slice());
        assert_eq!(
            PeerPieces::of(bits(0b1111_1000), 5).claim(),
            Pieces::Everything
        );
        assert_eq!(PeerPieces::of(bits(0), 5).claim(), Pieces::Nothing);
        assert!(matches!(
            PeerPieces::of(bits(0b1111_0000), 5).claim(),
            Pieces::Map(_)
        ));
    }
}
