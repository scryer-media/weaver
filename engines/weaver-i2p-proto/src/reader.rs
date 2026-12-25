// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Big-endian fields taken in order from borrowed bytes. Each format turns
//! [`Short`] into its own error.

/// The input ended before the field did.
#[derive(Debug)]
pub(crate) struct Short;

pub(crate) struct Reader<'a>(pub(crate) &'a [u8]);

impl<'a> Reader<'a> {
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], Short> {
        self.0.split_off(..len).ok_or(Short)
    }

    pub(crate) fn fixed<const N: usize>(&mut self) -> Result<&'a [u8; N], Short> {
        self.take(N)?.try_into().map_err(|_| Short)
    }

    pub(crate) fn byte(&mut self) -> Result<u8, Short> {
        Ok(self.fixed::<1>()?[0])
    }

    pub(crate) fn short(&mut self) -> Result<u16, Short> {
        Ok(u16::from_be_bytes(*self.fixed()?))
    }

    pub(crate) fn word(&mut self) -> Result<u32, Short> {
        Ok(u32::from_be_bytes(*self.fixed()?))
    }

    /// Bytes behind a one-byte length.
    pub(crate) fn string(&mut self) -> Result<&'a [u8], Short> {
        let len = self.byte()?;
        self.take(len.into())
    }

    /// Bytes behind a two-byte length.
    pub(crate) fn section(&mut self) -> Result<&'a [u8], Short> {
        let len = self.short()?;
        self.take(len.into())
    }
}
