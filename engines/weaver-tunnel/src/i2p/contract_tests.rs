// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The `I2pLeg` contract, run against the SAM leg on a bridge double.
mod sam {
    crate::i2p_leg_contract!(crate::i2p::fixture::SamNetwork::new());
}
