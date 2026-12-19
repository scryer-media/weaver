// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A byte vector written as one binary value (`#[serde(with = ..)]`), not as
// a sequence of numbers: MessagePack then keeps it at one byte a byte. It
// reads back from a binary value or a sequence of bytes.

use std::fmt;

use serde::de::{self, SeqAccess, Visitor};
use serde::{Deserializer, Serializer};

pub(crate) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(bytes)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    deserializer.deserialize_byte_buf(Bytes)
}

struct Bytes;

impl<'de> Visitor<'de> for Bytes {
    type Value = Vec<u8>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("bytes")
    }

    fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Vec<u8>, E> {
        Ok(bytes.to_vec())
    }

    fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> Result<Vec<u8>, E> {
        Ok(bytes)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<u8>, A::Error> {
        // The hint is the writer's word: it sizes nothing past a small bound.
        let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(4096));
        while let Some(byte) = seq.next_element()? {
            bytes.push(byte);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Held(#[serde(with = "super")] Vec<u8>);

    // Written as one MessagePack bin value, and read back from it or from
    // an array of numbers.
    #[test]
    fn bytes_are_written_as_one_binary_value() {
        let held = Held(vec![0, 1, 0xff, 7]);
        let written = rmp_serde::to_vec(&held).unwrap();
        assert_eq!(written, [0xc4, 4, 0, 1, 0xff, 7]);
        assert_eq!(rmp_serde::from_slice::<Held>(&written).unwrap(), held);
        let array = rmp_serde::to_vec(&vec![0u8, 1, 0xff, 7]).unwrap();
        assert_eq!(rmp_serde::from_slice::<Held>(&array).unwrap(), held);
    }
}
