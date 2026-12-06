// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// bcrypt as Proton's password hash uses it: `$2y$`, a 16-byte salt, the
// password NUL-terminated and cut at 72 bytes, the result in bcrypt's own
// base64. Translated from proton-srp 0.8.4 (src/pmhash.rs, `bcrypt_hash`)
// and the bcrypt crate it calls (bcrypt 0.17.1, src/bcrypt.rs and
// src/lib.rs), modified 2026-12-06: written against the blowfish crate's
// bcrypt hooks directly, with the cost fixed by the caller and every
// intermediate buffer zeroized.
//
// proton-srp: Copyright (c) 2025 Proton AG. bcrypt: Copyright (c) 2020
// Vincent Prouillet. Both under the MIT License:
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to permit
// persons to whom the Software is furnished to do so, subject to the
// following conditions:
//
// The above copyright notice and this permission notice shall be included
// in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN
// NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
// DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR
// OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE
// USE OR OTHER DEALINGS IN THE SOFTWARE.

use base64::Engine as _;
use base64::alphabet::BCRYPT;
use base64::engine::general_purpose::{GeneralPurpose, NO_PAD};
use blowfish::Blowfish;
use zeroize::Zeroizing;

pub const SALT_LEN: usize = 16;
// The cost Proton's password hash uses.
pub const PROTON_COST: u32 = 10;
// bcrypt reads at most this many bytes of the password, its NUL included.
const MAX_KEY_LEN: usize = 72;
// "OrpheanBeholderScryDoubt", the text bcrypt encrypts.
const MAGIC: [u32; 6] = [
    0x4f72_7068,
    0x6561_6e42,
    0x6568_6f6c,
    0x6465_7253,
    0x6372_7944,
    0x6f75_6274,
];

// bcrypt's alphabet, without padding.
pub const BCRYPT_BASE64: GeneralPurpose = GeneralPurpose::new(&BCRYPT, NO_PAD);

// The 24 bytes bcrypt makes from `key` (already NUL-terminated and at most
// 72 bytes long) at `cost`.
fn raw(cost: u32, salt: &[u8; SALT_LEN], key: &[u8]) -> Zeroizing<[u8; 24]> {
    debug_assert!(!key.is_empty() && key.len() <= MAX_KEY_LEN && cost < 32);
    let mut state = Blowfish::bc_init_state();
    state.salted_expand_key(salt, key);
    for _ in 0..1u32 << cost {
        state.bc_expand_key(key);
        state.bc_expand_key(salt);
    }
    let mut text = Zeroizing::new(MAGIC);
    let mut output = Zeroizing::new([0u8; 24]);
    for pair in 0..3 {
        let i = pair * 2;
        for _ in 0..64 {
            let [left, right] = state.bc_encrypt([text[i], text[i + 1]]);
            text[i] = left;
            text[i + 1] = right;
        }
        output[i * 4..i * 4 + 4].copy_from_slice(&text[i].to_be_bytes());
        output[(i + 1) * 4..(i + 1) * 4 + 4].copy_from_slice(&text[i + 1].to_be_bytes());
    }
    output
}

// `$2y$<cost>$<salt><hash>`, 60 bytes, as PHP and Proton write it.
pub fn hash_2y(password: &[u8], cost: u32, salt: &[u8; SALT_LEN]) -> Zeroizing<Vec<u8>> {
    let cost = cost.clamp(4, 31);
    let mut key = Zeroizing::new(Vec::with_capacity(password.len().min(MAX_KEY_LEN) + 1));
    key.extend_from_slice(&password[..password.len().min(MAX_KEY_LEN)]);
    key.push(0);
    key.truncate(MAX_KEY_LEN);
    let digest = raw(cost, salt, &key);
    let mut out = Zeroizing::new(Vec::with_capacity(60));
    out.extend_from_slice(format!("$2y${cost:02}$").as_bytes());
    out.extend_from_slice(BCRYPT_BASE64.encode(salt).as_bytes());
    // bcrypt keeps 23 of the 24 bytes.
    let encoded = Zeroizing::new(BCRYPT_BASE64.encode(&digest[..23]));
    out.extend_from_slice(encoded.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;

    // Proton's mailbox password hashes: proton-srp 0.8.4, tests/pmhash.rs
    // (Copyright (c) 2025 Proton AG, MIT License). Salts are standard base64.
    #[test]
    fn proton_mailbox_hashes() {
        for (password, salt, expected) in [
            (
                "password",
                "imK9IHsRcA2Zsv+yROZgbw==",
                "$2y$10$gkI7GFqPa.0Xqt8wPMXeZuQ.Gd9rSsqE0xQ8Qcf0Q9ckInb4hIzOu",
            ),
            (
                "a loooong password~~~?\n\n",
                "6hGAnuIZ7Dgf3f/diExc6A==",
                "$2y$10$4fE.lsGX5Bed1d9bgCva4.5x5DgJBFXMNlS93R3YxYVVxR7Jq8V3q",
            ),
            (
                "t",
                "rNBLbNt14Nuo9lzr6/QpVg==",
                "$2y$10$pL/JZLrz2Lsm7jxp49OnTeQSN9nb4NyO/HCMNYgPTztxZHDF9XRVO",
            ),
        ] {
            let salt: [u8; SALT_LEN] = STANDARD.decode(salt).unwrap().try_into().unwrap();
            let hash = hash_2y(password.as_bytes(), PROTON_COST, &salt);
            assert_eq!(hash.as_slice(), expected.as_bytes(), "{password:?}");
        }
    }

    // Published bcrypt hashes, from the bcrypt crate 0.17.1's tests
    // (src/lib.rs; the empty password is jBCrypt's vector), Copyright (c)
    // 2020 Vincent Prouillet, MIT License. Their salt and hash follow the
    // `$2a$`/`$2b$` prefix, which for these inputs computes as `$2y$` does.
    #[test]
    fn published_hashes() {
        for (password, expected) in [
            (
                "My S3cre7 P@55w0rd!".to_owned(),
                "$2b$05$HlFShUxTu4ZHHfOLJwfmCeDj/kuKFKboanXtDJXxCC7aIPTUgxNDe",
            ),
            (
                "password".to_owned(),
                "$2a$04$UuTkLRZZ6QofpDOlMz32MuuxEHA43WOemOYHPz6.SjsVsyO1tDU96",
            ),
            (
                "correctbatteryhorsestapler".to_owned(),
                "$2b$04$EGdrhbKUv8Oc9vGiXX0HQOxSg445d458Muh7DAHskb6QbtCvdxcie",
            ),
            (
                String::new(),
                "$2a$06$DCq7YPn5Rq63x1Lad4cll.TV4S6ytwfsfvkgY8jIucDrjc8deX1s.",
            ),
            // Past 72 bytes the password is cut.
            (
                "x".repeat(100),
                "$2a$05$......................YgIDy4hFBdVlc/6LHnD9mX488r9cLd2",
            ),
        ] {
            let cost: u32 = expected[4..6].parse().unwrap();
            let salt: [u8; SALT_LEN] = BCRYPT_BASE64
                .decode(&expected[7..29])
                .unwrap()
                .try_into()
                .unwrap();
            let hash = hash_2y(password.as_bytes(), cost, &salt);
            assert_eq!(&hash[..4], b"$2y$");
            assert_eq!(&hash[4..], &expected.as_bytes()[4..], "{password:?}");
        }
    }

    #[test]
    fn passwords_past_72_bytes_are_cut() {
        let salt = [7u8; SALT_LEN];
        let long = "y".repeat(72);
        let longer = "y".repeat(90);
        assert_eq!(
            hash_2y(long.as_bytes(), 4, &salt),
            hash_2y(longer.as_bytes(), 4, &salt)
        );
    }
}
