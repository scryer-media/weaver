// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A small bencode writer for the fixtures. Keys are written in the order
//! given, so a test can also write what no client would.

#[derive(Clone)]
pub(super) enum Ben {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Ben>),
    Dict(Vec<(&'static str, Ben)>),
    /// Bytes put in as they are.
    Raw(Vec<u8>),
}

pub(super) fn text(text: &str) -> Ben {
    Ben::Bytes(text.as_bytes().to_vec())
}

pub(super) fn texts(items: &[&str]) -> Ben {
    Ben::List(items.iter().map(|item| text(item)).collect())
}

pub(super) fn ints(items: &[i64]) -> Ben {
    Ben::List(items.iter().map(|&item| Ben::Int(item)).collect())
}

/// A list of `count` times `item`.
pub(super) fn repeated(item: &[u8], count: usize) -> Ben {
    let mut raw = vec![b'l'];
    raw.extend(item.repeat(count));
    raw.push(b'e');
    Ben::Raw(raw)
}

impl Ben {
    pub(super) fn write(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_to(&mut out);
        out
    }

    fn write_to(&self, out: &mut Vec<u8>) {
        match self {
            Self::Int(number) => out.extend(format!("i{number}e").bytes()),
            Self::Bytes(bytes) => write_bytes(bytes, out),
            Self::List(items) => {
                out.push(b'l');
                for item in items {
                    item.write_to(out);
                }
                out.push(b'e');
            }
            Self::Dict(entries) => {
                out.push(b'd');
                for (name, value) in entries {
                    write_bytes(name.as_bytes(), out);
                    value.write_to(out);
                }
                out.push(b'e');
            }
            Self::Raw(raw) => out.extend(raw),
        }
    }

    /// The dictionary with `name` set to `value`.
    pub(super) fn with(mut self, name: &'static str, value: Ben) -> Self {
        let Self::Dict(entries) = &mut self else {
            panic!("only a dictionary has keys");
        };
        match entries.iter_mut().find(|(key, _)| *key == name) {
            Some((_, old)) => *old = value,
            None => entries.push((name, value)),
        }
        self
    }

    /// The dictionary without `name`.
    pub(super) fn without(mut self, name: &str) -> Self {
        let Self::Dict(entries) = &mut self else {
            panic!("only a dictionary has keys");
        };
        entries.retain(|(key, _)| *key != name);
        self
    }
}

fn write_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend(format!("{}:", bytes.len()).bytes());
    out.extend(bytes);
}
