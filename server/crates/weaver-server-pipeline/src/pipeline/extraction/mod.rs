// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub(crate) mod error;
pub(crate) use weaver_server_disk::pipeline::extraction::safety;

pub use error::ExtractionError;
pub(crate) use safety::unwanted_extension_reason;
pub use safety::{
    ExtractionFailure, ExtractionLimits, ExtractionRejectionReason, ProcessMemoryBudget,
};
