// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Why the live pool cannot lend a server's connections to a speed test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LeaseRefusal {
    #[error("its health tracker has it out of service")]
    OutOfService,
    #[error("it has {configured} connections, fewer than the {planned} the run planned")]
    TooFewConnections { configured: usize, planned: u16 },
}
