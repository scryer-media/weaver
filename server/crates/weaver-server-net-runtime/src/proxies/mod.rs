// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub use weaver_server_net::proxies::dns;
pub mod dns_persistence;
pub use dns_persistence::ProxiesDnsPersistenceQueries;
pub use dns_persistence::validate_restored_dns;
pub use dns_persistence::{StoredDns, UnreadableDnsList};
pub use weaver_server_net::proxies::fault;
pub use weaver_server_net::proxies::interfaces;
pub use weaver_server_net::proxies::model;
pub use weaver_server_net::proxies::network;
pub mod browsing_proxy;
pub mod i2p_list;
pub mod network_metrics;
pub mod network_persistence;
pub use network_persistence::ProxiesNetworkPersistenceQueries;
pub use network_persistence::lock_network;
pub mod network_runtime;
pub mod persistence;
pub use persistence::{ProxiesPersistenceQueries, SavedRoutes};
pub use weaver_server_net::proxies::pool_stage;
pub use weaver_server_net::proxies::refusal;
pub use weaver_server_net::proxies::route_health;
pub mod route_error;
pub use route_error::{
    BridgeFault, FetchlessRoute, HopInvalid, MissingPart, RouteError, RouteFault,
};
pub mod reload_error;
pub use reload_error::ReloadError;
#[cfg(target_os = "android")]
pub mod android_tls;
pub mod routed_http;
pub mod runtime;
pub mod socket_ledger;
pub use dns::*;
pub use fault::{ProxyFault, ProxyFaultCode, ProxyTestPass, fault_params};
pub use interfaces::*;
pub use model::*;
pub use network::*;
pub use network_runtime::*;
pub use pool_stage::*;
pub use refusal::*;
pub use route_health::{QUIET_PERIOD, RouteChange, RouteEvent, RouteHealth, RouteKind};
pub use routed_http::{AdmitError, Admitted, admit, pinned, start_bridge, through_bridge};
pub use routed_http::{
    AttemptError, FailedAt, FetchCause, FetchFailure, FetchFailureKind, RequestFault, fetch_on,
};
pub use routed_http::{
    BodyError, FetchOptions, FetchPath, PathBridge, RoutedBody, read_body, routed_fetch,
    with_routed_client,
};
pub use routed_http::{FirstRequest, routed_request};
pub use routed_http::{I2pAddressFault, i2p_address_fault, names_i2p_host};
pub use routed_http::{PublicAddress, PublicAddressFault, leg_public_address, public_address};
pub use routed_http::{RedirectFault, UrlFault, UrlRefused};
pub use routed_http::{RoutedReply, RoutedRequest, routed_send};
pub use runtime::*;
pub use socket_ledger::*;
pub use weaver_server_net::proxies::weighted;
pub use weaver_server_net::proxies::{
    Held, LegDown, LegFault, LegReason, LegReasonCode, LegWarning, LegWarnings, NamesRefused,
    RungState, TunnelOverBudget,
};
pub use weighted::*;
