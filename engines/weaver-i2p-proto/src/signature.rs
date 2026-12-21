// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P signatures. Only destinations can use DSA. Only SU3 uses RSA.

use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA512, digest};
use ed25519_dalek::{Signature, VerifyingKey};
use rsa::{BoxedUint, Pkcs1v15Sign, PublicKey};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidSignature;

/// Ed25519 without the small-order exceptions accepted by some routers.
pub fn ed25519(
    key: &[u8; 32],
    message: &[u8],
    signature: &[u8; 64],
) -> Result<(), InvalidSignature> {
    VerifyingKey::from_bytes(key)
        .and_then(|key| key.verify_strict(message, &Signature::from_bytes(signature)))
        .map_err(|_| InvalidSignature)
}

// Fixed I2P DSA domain parameters, big endian (CryptoConstants.dsap, dsaq, dsag).
const P: [u8; 128] = [
    0x9c, 0x05, 0xb2, 0xaa, 0x96, 0x0d, 0x9b, 0x97, 0xb8, 0x93, 0x19, 0x63, 0xc9, 0xcc, 0x9e, 0x8c,
    0x30, 0x26, 0xe9, 0xb8, 0xed, 0x92, 0xfa, 0xd0, 0xa6, 0x9c, 0xc8, 0x86, 0xd5, 0xbf, 0x80, 0x15,
    0xfc, 0xad, 0xae, 0x31, 0xa0, 0xad, 0x18, 0xfa, 0xb3, 0xf0, 0x1b, 0x00, 0xa3, 0x58, 0xde, 0x23,
    0x76, 0x55, 0xc4, 0x96, 0x4a, 0xfa, 0xa2, 0xb3, 0x37, 0xe9, 0x6a, 0xd3, 0x16, 0xb9, 0xfb, 0x1c,
    0xc5, 0x64, 0xb5, 0xae, 0xc5, 0xb6, 0x9a, 0x9f, 0xf6, 0xc3, 0xe4, 0x54, 0x87, 0x07, 0xfe, 0xf8,
    0x50, 0x3d, 0x91, 0xdd, 0x86, 0x02, 0xe8, 0x67, 0xe6, 0xd3, 0x5d, 0x22, 0x35, 0xc1, 0x86, 0x9c,
    0xe2, 0x47, 0x9c, 0x3b, 0x9d, 0x54, 0x01, 0xde, 0x04, 0xe0, 0x72, 0x7f, 0xb3, 0x3d, 0x65, 0x11,
    0x28, 0x5d, 0x4c, 0xf2, 0x95, 0x38, 0xd9, 0xe3, 0xb6, 0x05, 0x1f, 0x5b, 0x22, 0xcc, 0x1c, 0x93,
];
const Q: [u8; 20] = [
    0xa5, 0xdf, 0xc2, 0x8f, 0xef, 0x4c, 0xa1, 0xe2, 0x86, 0x74, 0x4c, 0xd8, 0xee, 0xd9, 0xd2, 0x9d,
    0x68, 0x40, 0x46, 0xb7,
];
const G: [u8; 128] = [
    0x0c, 0x1f, 0x4d, 0x27, 0xd4, 0x00, 0x93, 0xb4, 0x29, 0xe9, 0x62, 0xd7, 0x22, 0x38, 0x24, 0xe0,
    0xbb, 0xc4, 0x7e, 0x7c, 0x83, 0x2a, 0x39, 0x23, 0x6f, 0xc6, 0x83, 0xaf, 0x84, 0x88, 0x95, 0x81,
    0x07, 0x5f, 0xf9, 0x08, 0x2e, 0xd3, 0x23, 0x53, 0xd4, 0x37, 0x4d, 0x73, 0x01, 0xcd, 0xa1, 0xd2,
    0x3c, 0x43, 0x1f, 0x46, 0x98, 0x59, 0x9d, 0xda, 0x02, 0x45, 0x18, 0x24, 0xff, 0x36, 0x97, 0x52,
    0x59, 0x36, 0x47, 0xcc, 0x3d, 0xdc, 0x19, 0x7d, 0xe9, 0x85, 0xe4, 0x3d, 0x13, 0x6c, 0xdc, 0xfc,
    0x6b, 0xd5, 0x40, 0x9c, 0xd2, 0xf4, 0x50, 0x82, 0x11, 0x42, 0xa5, 0xe6, 0xf8, 0xeb, 0x1c, 0x3a,
    0xb5, 0xd0, 0x48, 0x4b, 0x81, 0x29, 0xfc, 0xf1, 0x7b, 0xce, 0x4f, 0x7f, 0x33, 0x32, 0x1c, 0x3c,
    0xb3, 0xdb, 0xb1, 0x4a, 0x90, 0x5e, 0x7b, 0x2b, 0x3e, 0x93, 0xbe, 0x47, 0x08, 0xcb, 0xcc, 0x82,
];

/// Heap a DSA check is charged for. The native check holds less: the group,
/// the key and the signature as integers of at most 1024 bits, one Montgomery
/// context for the modulus and the windows of two 160-bit exponentiations.
/// The charge predates it and is kept as the upper bound; an Ed25519 check
/// holds none.
pub const DSA_SCRATCH: usize = 32 * 256 + 2 * 16 * 128;

/// Verify a legacy destination signature, encoded as two fixed-width integers.
/// Expensive. Run this on the bounded verification workers.
pub fn dsa_sha1(
    key: &[u8; 128],
    message: &[u8],
    signature: &[u8; 40],
) -> Result<(), InvalidSignature> {
    let small = key[..127].iter().all(|byte| *byte == 0) && key[127] < 2;
    if small || key >= &P {
        return Err(InvalidSignature);
    }
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, message);
    let (r, s) = signature.split_at(20);
    native::verify(key, hash.as_ref(), r, s)
        .filter(|valid| *valid)
        .map(|_| ())
        .ok_or(InvalidSignature)
}

/// DSA over the fixed I2P group on the native library `aws-lc-rs` links.
/// `aws-lc-rs` has no DSA entry and the default `aws-lc-sys` bindings leave
/// these functions out, so they are declared here under that version's symbol
/// prefix: a version change that misses this module fails at link.
#[allow(unsafe_code)]
mod native {
    use super::{G, P, Q};
    use aws_lc_sys::{BIGNUM, BN_bin2bn, BN_free, DSA, DSA_SIG, ERR_clear_error};
    use std::os::raw::c_int;
    use std::ptr::null_mut;

    unsafe extern "C" {
        #[link_name = "aws_lc_0_48_0_DSA_new"]
        fn DSA_new() -> *mut DSA;
        #[link_name = "aws_lc_0_48_0_DSA_free"]
        fn DSA_free(dsa: *mut DSA);
        #[link_name = "aws_lc_0_48_0_DSA_set0_pqg"]
        fn DSA_set0_pqg(dsa: *mut DSA, p: *mut BIGNUM, q: *mut BIGNUM, g: *mut BIGNUM) -> c_int;
        #[link_name = "aws_lc_0_48_0_DSA_set0_key"]
        fn DSA_set0_key(dsa: *mut DSA, public: *mut BIGNUM, private: *mut BIGNUM) -> c_int;
        #[link_name = "aws_lc_0_48_0_DSA_SIG_new"]
        fn DSA_SIG_new() -> *mut DSA_SIG;
        #[link_name = "aws_lc_0_48_0_DSA_SIG_free"]
        fn DSA_SIG_free(sig: *mut DSA_SIG);
        #[link_name = "aws_lc_0_48_0_DSA_SIG_set0"]
        fn DSA_SIG_set0(sig: *mut DSA_SIG, r: *mut BIGNUM, s: *mut BIGNUM) -> c_int;
        #[link_name = "aws_lc_0_48_0_DSA_do_check_signature"]
        fn DSA_do_check_signature(
            valid: *mut c_int,
            digest: *const u8,
            digest_len: usize,
            sig: *const DSA_SIG,
            dsa: *const DSA,
        ) -> c_int;
    }

    /// An integer this module owns until a `set0` call takes it.
    struct Number(*mut BIGNUM);

    impl Number {
        fn new(bytes: &[u8]) -> Option<Self> {
            // SAFETY: reads exactly `bytes.len()` bytes and returns a new
            // integer, or null when it cannot allocate one.
            let number = unsafe { BN_bin2bn(bytes.as_ptr(), bytes.len(), null_mut()) };
            (!number.is_null()).then_some(Self(number))
        }
    }

    impl Drop for Number {
        fn drop(&mut self) {
            // SAFETY: the integer came from `BN_bin2bn` and is still owned.
            unsafe { BN_free(self.0) }
        }
    }

    struct Key(*mut DSA);

    impl Drop for Key {
        fn drop(&mut self) {
            // SAFETY: the key came from `DSA_new`; freeing it frees what it took.
            unsafe { DSA_free(self.0) }
        }
    }

    struct Signature(*mut DSA_SIG);

    impl Drop for Signature {
        fn drop(&mut self) {
            // SAFETY: the signature came from `DSA_SIG_new`.
            unsafe { DSA_SIG_free(self.0) }
        }
    }

    /// Whether `(r, s)` signs `hash` under `public`. `None` when the library
    /// could not run the check.
    pub(super) fn verify(public: &[u8], hash: &[u8], r: &[u8], s: &[u8]) -> Option<bool> {
        let checked = check(public, hash, r, s);
        if checked.is_none() {
            // SAFETY: clears this thread's error queue, which a failed call fills.
            unsafe { ERR_clear_error() }
        }
        checked
    }

    fn check(public: &[u8], hash: &[u8], r: &[u8], s: &[u8]) -> Option<bool> {
        let [p, q, g] = [Number::new(&P)?, Number::new(&Q)?, Number::new(&G)?];
        let [public, r, s] = [Number::new(public)?, Number::new(r)?, Number::new(s)?];
        // SAFETY: each pointer is null or a live object of its own type. A
        // `set0` call that returns 1 owns the integers it was given, so they
        // are forgotten here and freed with their owner; one that fails took
        // none, and they drop here. Nothing is retained past the call.
        unsafe {
            let key = Key(DSA_new());
            let sig = Signature(DSA_SIG_new());
            if key.0.is_null() || sig.0.is_null() {
                return None;
            }
            if DSA_set0_pqg(key.0, p.0, q.0, g.0) != 1 {
                return None;
            }
            std::mem::forget([p, q, g]);
            if DSA_set0_key(key.0, public.0, null_mut()) != 1 {
                return None;
            }
            std::mem::forget(public);
            if DSA_SIG_set0(sig.0, r.0, s.0) != 1 {
                return None;
            }
            std::mem::forget([r, s]);
            let mut valid = 0;
            let ran = DSA_do_check_signature(&mut valid, hash.as_ptr(), hash.len(), sig.0, key.0);
            (ran == 1).then_some(valid == 1)
        }
    }
}

/// SU3 type 6 signs the SHA-512 digest without a DigestInfo prefix
/// (Java SU3File.verifyAndMigrate and DSAEngine's NONEwithRSA).
/// Supply the modulus of the trusted I2P signing key, never a key from the file.
pub fn su3_rsa4096(
    modulus: &[u8; 512],
    signed: &[u8],
    signature: &[u8; 512],
) -> Result<(), InvalidSignature> {
    if modulus[0] & 0x80 == 0 {
        return Err(InvalidSignature);
    }
    let n = BoxedUint::from_be_slice(modulus, 4096).map_err(|_| InvalidSignature)?;
    let key = PublicKey::new(n, BoxedUint::from(65537u32)).map_err(|_| InvalidSignature)?;
    key.verify(
        Pkcs1v15Sign::new_unprefixed(),
        digest(&SHA512, signed).as_ref(),
        signature,
    )
    .map_err(|_| InvalidSignature)
}

#[cfg(test)]
mod tests;
