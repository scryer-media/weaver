// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::Serialize;
use serde_json::Serializer;

use super::{FIRST_BUFFER, Kept, Layout, Portable, WriteJson};
use crate::{ErrorKind, JsonError};

impl WriteJson for Portable {
    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError> {
        let mut out = Vec::with_capacity(FIRST_BUFFER);
        write(&mut out, value, layout).map_err(|_| JsonError::new(ErrorKind::Unwritable))?;
        Ok(out)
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
