// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Error, Role};

/// Optional build parameters in KiB/s. Only an inbound gateway
/// receives a throughput limit from the tunnel creator.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Bandwidth {
    pub minimum: Option<u32>,
    pub requested: Option<u32>,
    pub limit: Option<u32>,
}

impl Bandwidth {
    pub(super) fn parse(body: &[u8], role: Role) -> Result<Self, Error> {
        let (size, rest) = body.split_first_chunk().ok_or(Error::InvalidPath)?;
        let len = usize::from(u16::from_be_bytes(*size));
        let mut fields = rest.get(..len).ok_or(Error::InvalidPath)?;
        let mut previous = None;
        let mut result = Self::default();
        while !fields.is_empty() {
            let name = string(&mut fields, b'=')?;
            if name.is_empty() || previous.is_some_and(|p| p >= name) {
                return Err(Error::InvalidPath);
            }
            previous = Some(name);
            let value = string(&mut fields, b';')?;
            let option = match name {
                b"m" => &mut result.minimum,
                b"r" => &mut result.requested,
                b"l" if role == Role::Gateway => &mut result.limit,
                b"l" => return Err(Error::InvalidPath),
                _ => continue,
            };
            if !value.iter().all(u8::is_ascii_digit) {
                return Err(Error::InvalidPath);
            }
            let n = std::str::from_utf8(value)
                .ok()
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|&v| v > 0)
                .ok_or(Error::InvalidPath)?;
            *option = Some(n);
        }
        let mut prior = 0;
        for n in [result.minimum, result.requested, result.limit]
            .into_iter()
            .flatten()
        {
            if n < prior {
                return Err(Error::InvalidPath);
            }
            prior = n;
        }
        Ok(result)
    }

    pub(super) fn offer(self, available: u32) -> Option<u32> {
        let requested = self.requested.or(self.minimum)?;
        Some(available.min(requested))
    }
}

fn string<'a>(bytes: &mut &'a [u8], delimiter: u8) -> Result<&'a [u8], Error> {
    let len = bytes.split_off_first().ok_or(Error::InvalidPath)?;
    let value = bytes
        .split_off(..usize::from(*len))
        .ok_or(Error::InvalidPath)?;
    if bytes.split_off_first() != Some(&delimiter) {
        return Err(Error::InvalidPath);
    }
    Ok(value)
}
