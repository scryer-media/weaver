// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::Serialize;
use serde_json::Serializer;

use super::{Kept, Layout, Portable, WriteJson};
use crate::{ErrorKind, JsonError};

impl WriteJson for Portable {
    fn extend<T: Serialize + ?Sized>(
        out: &mut Vec<u8>,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        write(out, value, layout).map_err(|_| JsonError::new(ErrorKind::Unwritable))
    }

    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError> {
        match layout {
            Layout::Compact => serde_json::to_vec(value),
            Layout::Pretty => serde_json::to_vec_pretty(value),
        }
        .map_err(|_| JsonError::new(ErrorKind::Unwritable))
    }

    fn to_string<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<String, JsonError> {
        match layout {
            Layout::Compact => serde_json::to_string(value),
            Layout::Pretty => serde_json::to_string_pretty(value),
        }
        .map_err(|_| JsonError::new(ErrorKind::Unwritable))
    }

    fn to_writer<W: io::Write, T: Serialize + ?Sized>(
        writer: W,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        let mut kept = Kept::new(writer);
        let written = write(&mut kept, value, layout);
        kept.finish(written)
    }
}

fn write<W: io::Write, T: Serialize + ?Sized>(
    writer: W,
    value: &T,
    layout: Layout,
) -> serde_json::Result<()> {
    match layout {
        Layout::Compact => value.serialize(&mut Serializer::new(writer)),
        Layout::Pretty => value.serialize(&mut Serializer::pretty(writer)),
    }
}
