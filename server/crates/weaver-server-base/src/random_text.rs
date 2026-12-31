// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Secrets Weaver makes for people to copy: letters and digits, each equally
// likely.

const LETTERS_AND_DIGITS: &[u8; 62] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

// `chars` of them drawn from `fill`: a byte past the last whole multiple of
// the alphabet is dropped, so no character is likelier than another.
pub fn letters_and_digits<E>(
    chars: usize,
    mut fill: impl FnMut(&mut [u8]) -> Result<(), E>,
) -> Result<String, E> {
    let limit = (256 / LETTERS_AND_DIGITS.len() * LETTERS_AND_DIGITS.len()) as u8;
    let mut out = String::with_capacity(chars);
    let mut bytes = [0u8; 64];
    while out.len() < chars {
        fill(&mut bytes)?;
        for &byte in bytes.iter().filter(|&&byte| byte < limit) {
            if out.len() == chars {
                break;
            }
            out.push(char::from(
                LETTERS_AND_DIGITS[usize::from(byte) % LETTERS_AND_DIGITS.len()],
            ));
        }
    }
    Ok(out)
}
