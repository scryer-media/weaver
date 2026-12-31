// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P Elligator2 for Montgomery public keys over GF(2^255 - 19).
//!
//! Inputs and outputs are public. No scalar or shared secret enters the map.
//! Field operations use fiat-crypto's portable u64/u128 backend. Both directions
//! use fixed exponentiation schedules and conditional moves.

use fiat_crypto::curve25519_64::{
    fiat_25519_add, fiat_25519_carry, fiat_25519_carry_mul, fiat_25519_carry_square,
    fiat_25519_cmovznz_u64, fiat_25519_from_bytes, fiat_25519_loose_field_element as Loose,
    fiat_25519_opp, fiat_25519_relax, fiat_25519_tight_field_element as Tight, fiat_25519_to_bytes,
};

/// Encode a public key with a fresh, uniformly random byte from the caller.
/// Bit 0 selects the alternative representative and bits 6 and 7 pad the wire
/// value. On failure, discard the ephemeral key pair and generate a new one.
/// As in the Java and i2pd vectors, all 256 little-endian key bits count mod p.
#[must_use]
pub fn encode(public_key: &[u8; 32], random: u8) -> Option<[u8; 32]> {
    let x = Field::from_bytes(*public_key);
    let other = -(x + A);

    // The two candidates have r² = x/(2*other) and other/(2*x).
    // They share the inverse square root of q = 2*x*other.
    let q = (x + x) * other;
    let inverse_root = q.pow_p_minus_5_over_8();
    let check = q * inverse_root.square();
    let flip = check.equal(-ONE);
    let corrected = inverse_root.select(inverse_root * SQRT_MINUS_ONE, flip);
    let candidate = x.select(other, random & 1) * corrected;

    // Doubling wraps modulo the odd prime exactly for the larger root.
    let larger = (candidate + candidate).parity();
    let r = candidate.select(-candidate, larger);
    let mut wire = r.bytes();
    wire[31] |= random & 0xc0;

    // A square q alone would also accept some twist inputs. At x=0
    // the inverse root above is zero, giving r=0 for either choice.
    let square = check.equal(ONE) | flip;
    let valid = (square & x.on_curve()) | x.equal(ZERO);
    (valid & r.in_range() == 1).then_some(wire)
}

/// Decode an I2P representative, ignoring its two padding bits.
/// The result is a canonical public coordinate. Key agreement must still
/// reject a low-order peer key (in particular, zero).
#[must_use]
pub fn decode(representative: &[u8; 32]) -> Option<[u8; 32]> {
    let mut bytes = *representative;
    bytes[31] &= 0x3f;
    let r = Field::from_bytes(bytes);
    let v = -A * (ONE + (r + r) * r).inverse();
    let x = (-(v + A)).select(v, v.on_curve());
    (r.in_range() == 1).then_some(x.bytes())
}

#[derive(Clone, Copy)]
struct Field(Tight);

const ZERO: Field = Field(Tight([0; 5]));
const ONE: Field = Field(Tight([1, 0, 0, 0, 0]));
const A: Field = Field(Tight([486662, 0, 0, 0, 0]));
// 2^((p-1)/4) in radix 2^51.
const SQRT_MINUS_ONE: Field = Field(Tight([
    1718705420411056,
    234908883556509,
    2233514472574048,
    2117202627021982,
    765476049583133,
]));

impl Field {
    fn from_bytes(mut bytes: [u8; 32]) -> Self {
        // fiat's input is 255 bits. Fold bit 255 using 2^255 = 19 mod p.
        let high = u64::from(bytes[31] >> 7);
        bytes[31] &= 0x7f;
        let mut low = ZERO;
        fiat_25519_from_bytes(&mut low.0, &bytes);
        low + Field(Tight([high * 19, 0, 0, 0, 0]))
    }

    fn bytes(self) -> [u8; 32] {
        let mut out = [0; 32];
        fiat_25519_to_bytes(&mut out, &self.0);
        out
    }

    fn parity(self) -> u8 {
        self.bytes()[0] & 1
    }

    fn in_range(self) -> u8 {
        // For 0 <= r < 2^254, 2r+1 is odd after reduction iff r < (p-1)/2.
        // Java rejects equality, even though i2pd accepts it.
        (self + self + ONE).parity()
    }

    fn equal(self, rhs: Self) -> u8 {
        let mut diff = 0;
        for (a, b) in self.bytes().into_iter().zip(rhs.bytes()) {
            diff |= a ^ b;
        }
        u8::from(diff == 0)
    }

    fn select(self, other: Self, bit: u8) -> Self {
        // Keep the move on values. When passed whole arrays, the optimizer
        // can select a pointer first and load only the chosen operand.
        #[inline(never)]
        fn limb(bit: u8, a: u64, b: u64) -> u64 {
            let mut out = 0;
            fiat_25519_cmovznz_u64(&mut out, bit, a, b);
            out
        }

        Self(Tight(std::array::from_fn(|i| {
            limb(bit, self.0[i], other.0[i])
        })))
    }

    fn relaxed(self) -> Loose {
        let mut out = Loose([0; 5]);
        fiat_25519_relax(&mut out, &self.0);
        out
    }

    fn carried(input: Loose) -> Self {
        let mut out = ZERO;
        fiat_25519_carry(&mut out.0, &input);
        out
    }

    fn square(self) -> Self {
        let mut out = ZERO;
        fiat_25519_carry_square(&mut out.0, &self.relaxed());
        out
    }

    fn squares(mut self, count: usize) -> Self {
        for _ in 0..count {
            self = self.square();
        }
        self
    }

    fn pow_p_minus_5_over_8(self) -> Self {
        // Each tN has exponent 2^N - 1. Finish at 2^252 - 3.
        let t2 = self.square() * self;
        let t4 = t2.squares(2) * t2;
        let t5 = t4.square() * self;
        let t10 = t5.squares(5) * t5;
        let t20 = t10.squares(10) * t10;
        let t40 = t20.squares(20) * t20;
        let t50 = t40.squares(10) * t10;
        let t100 = t50.squares(50) * t50;
        let t200 = t100.squares(100) * t100;
        let t250 = t200.squares(50) * t50;
        t250.squares(2) * self
    }

    fn inverse(self) -> Self {
        self.pow_p_minus_5_over_8().squares(3) * self.square() * self
    }

    fn on_curve(self) -> u8 {
        // Euler's criterion for a nonzero square y² = x(x(x+A)+1).
        let y2 = self * (self * (self + A) + ONE);
        (y2.pow_p_minus_5_over_8().square() * y2)
            .square()
            .equal(ONE)
    }
}

impl std::ops::Add for Field {
    type Output = Self;

    fn add(self, rhs: Self) -> Self {
        let mut sum = Loose([0; 5]);
        fiat_25519_add(&mut sum, &self.0, &rhs.0);
        Self::carried(sum)
    }
}

impl std::ops::Neg for Field {
    type Output = Self;

    fn neg(self) -> Self {
        let mut opposite = Loose([0; 5]);
        fiat_25519_opp(&mut opposite, &self.0);
        Self::carried(opposite)
    }
}

impl std::ops::Mul for Field {
    type Output = Self;

    fn mul(self, rhs: Self) -> Self {
        let mut product = ZERO;
        fiat_25519_carry_mul(&mut product.0, &self.relaxed(), &rhs.relaxed());
        product
    }
}

#[cfg(test)]
mod tests {
    use super::{decode, encode};

    fn bytes(value: &str) -> [u8; 32] {
        hex::decode(value).unwrap().try_into().unwrap()
    }

    #[test]
    fn java_and_i2pd_vectors() {
        // Elligator2.java TEST1 and TEST2, also in i2pd tests/test-elligator.cpp.
        let key = bytes("33951964003c940878063ccfd0348af42150ca16d2646f2c5856e8338377d880");
        let canonical = bytes("46951964003c940878063ccfd0348af42150ca16d2646f2c5856e8338377d800");
        for (choice, expected) in [
            (
                0,
                "2820b6b241e0f68a6c4a7fee3d978228ef3ae45533cd410aa91a415331d8612d",
            ),
            (
                1,
                "3cfb87c46c0b4575ca8175e0ed1c0ae9dae79db78df86997c4847b9f20b27718",
            ),
        ] {
            for padding in [0, 0x40, 0x80, 0xc0] {
                let mut wire = bytes(expected);
                wire[31] |= padding;
                assert_eq!(encode(&key, choice | padding), Some(wire));
                assert_eq!(decode(&wire), Some(canonical));
            }
        }
        let wire = bytes("e73507d38bae63992b3f57aac48c0abc14509589288457995a2b4ca3490aa207");
        let key = bytes("1e8afffed6bf53fe271ad572473262ded8faec68e5e67ef45ebb82eeba52604f");
        assert_eq!(decode(&wire), Some(key));
    }

    #[test]
    fn i2pd_second_decode_and_unrepresentable_key() {
        let wire = bytes("95a16019041dbefed9832048ede11928d90365f24a38aa7aef1b97e23954101b");
        let key = bytes("794f05ba3e3a72958022468c88981e0be5782be1e1145ce2c3c6fde16ded5363");
        assert_eq!(decode(&wire), Some(key));

        let failed = bytes("e6f66fdf6e230c603c5e6e59a254ea1476a13eb9511b9549846781e12e52230a");
        assert_eq!(encode(&failed, 0), None);
        assert_eq!(encode(&failed, 1), None);
    }

    #[test]
    fn java_boundary_excludes_i2pd_third_representative_in_both_directions() {
        let key3 = bytes("9cdb525555555555555555555555555555555555555555555555555555555555");
        let last = bytes("49a6feffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
        for padding in [0, 0x40, 0x80, 0xc0] {
            let mut r = [0xff; 32];
            r[31] = 0x3f | padding;
            r[0] = 0xf5;
            assert_eq!(decode(&r), Some(last));
            assert_eq!(encode(&last, padding | 1), Some(r));
            for low in 0xf6..=0xff {
                r[0] = low;
                assert_eq!(decode(&r), None);
            }
            assert_eq!(encode(&key3, padding), None);
            let alternate = encode(&key3, padding | 1).unwrap();
            assert_eq!(decode(&alternate), Some(key3));
        }
    }

    #[test]
    fn zero_and_twist_inputs() {
        let mut twist = [0; 32];
        twist[0] = 2;
        for choice in [0, 1] {
            assert_eq!(encode(&twist, choice), None);
            assert_eq!(encode(&[0; 32], choice), Some([0; 32]));
        }
        assert_eq!(decode(&[0; 32]), Some([0; 32]));
    }
}
