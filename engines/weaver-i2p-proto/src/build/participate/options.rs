// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Error, Role};
use crate::record::Mapping;

/// Optional build parameters in decimal KB/s. Only an inbound gateway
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
        let fields = Mapping::parse(rest.get(..len).ok_or(Error::InvalidPath)?)
            .map_err(|_| Error::InvalidPath)?;
        let mut result = Self::default();
        for (name, value) in fields.iter() {
            let option = match name {
                b"" => return Err(Error::InvalidPath),
                b"m" => &mut result.minimum,
                b"r" => &mut result.requested,
                b"l" if role == Role::Gateway => &mut result.limit,
                b"l" => return Err(Error::InvalidPath),
                _ => continue,
            };
            *option = Some(positive(value).ok_or(Error::InvalidPath)?);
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

fn positive(value: &[u8]) -> Option<u32> {
    if !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(value)
        .ok()?
        .parse()
        .ok()
        .filter(|&v| v > 0)
}

pub(in crate::build) fn grant(fields: &[u8], minimum: u32) -> Result<Option<u32>, Error> {
    let mapping = Mapping::parse(fields).map_err(|_| Error::InvalidReply)?;
    mapping
        .get(b"b")
        .map(|v| {
            positive(v)
                .filter(|&n| n >= minimum)
                .ok_or(Error::InvalidReply)
        })
        .transpose()
}

/// At most two sorted single-letter keys and ten digits per value.
pub(in crate::build) fn encode(target: &mut Vec<u8>, fields: &[(u8, u32)]) {
    let start = target.len();
    target.extend_from_slice(&[0, 0]);
    for &(key, n) in fields {
        let value = n.to_string();
        target.extend_from_slice(&[1, key, b'=', value.len() as u8]);
        target.extend_from_slice(value.as_bytes());
        target.push(b';');
    }
    target[start + 1] = (target.len() - start - 2) as u8;
}
