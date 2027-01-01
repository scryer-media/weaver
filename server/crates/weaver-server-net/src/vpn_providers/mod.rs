// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// VPN provider accounts: the operator links one, Weaver keeps the provider's
// server list, and WireGuard proxies are made from servers picked off it.
pub mod countries;
pub mod model;
pub mod refusal;
pub use countries::{CountryCodes, country_name};
pub use model::*;
pub use refusal::{VpnProviderRefusal, VpnProviderRefusalCode};
