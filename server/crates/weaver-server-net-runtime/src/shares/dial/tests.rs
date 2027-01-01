// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use weaver_tunnel::i2p::session::{Fault, NameFault as I2pName, Unreached};
use weaver_tunnel::pipe::{Capacity, ResolutionFailed, Skip, TimedOut};

use super::*;

fn tunnel(cause: DialCause) -> TunnelError {
    TunnelError::Dial {
        host: "nas.invalid".into(),
        port: 445,
        cause,
    }
}

fn beyond(cause: DialCause) -> DialError {
    DialError::Destination(io::Error::other(tunnel(cause)))
}

fn host_said(said: &str) -> DialError {
    DialError::Destination(HostLookupFailed::of(io::Error::other(said.to_owned())))
}

#[test]
fn each_dial_failure_has_its_refusal() {
    let io_error = |kind| io::Error::from(kind);
    for (error, expected) in [
        (
            DialError::Skipped(Skip::RungsUnavailable),
            DialRefused::RouteDown,
        ),
        (
            DialError::AtCapacity(Capacity::default()),
            DialRefused::RouteDown,
        ),
        (DialError::SessionBudget, DialRefused::RouteDown),
        (
            DialError::Bind(io_error(io::ErrorKind::AddrNotAvailable)),
            DialRefused::RouteDown,
        ),
        (
            DialError::Egress(io_error(io::ErrorKind::NetworkDown)),
            DialRefused::RouteDown,
        ),
        (
            DialError::Hop {
                proxy: 1,
                source: tunnel(DialCause::TunnelSilent),
            },
            DialRefused::RouteDown,
        ),
        (
            DialError::Destination(io_error(io::ErrorKind::HostUnreachable)),
            DialRefused::Unreachable,
        ),
        (
            DialError::Refused(io_error(io::ErrorKind::ConnectionRefused)),
            DialRefused::Refused,
        ),
        (
            DialError::I2p(Fault::Unreached(Unreached::NoReply)),
            DialRefused::Unreachable,
        ),
        (
            DialError::Timeout {
                stage: TimedOut::Preparation { member: 1 },
            },
            DialRefused::RouteDown,
        ),
        (
            DialError::Fatal(tunnel(DialCause::Unreachable)),
            DialRefused::RouteDown,
        ),
    ] {
        assert_eq!(refused(&error), expected, "{error:?}");
    }
}

#[test]
fn a_destination_failure_is_read_from_the_cause_it_carries() {
    for (error, expected) in [
        (
            DialError::Destination(io::Error::other(ResolutionFailed)),
            DialRefused::NameNotFound,
        ),
        (
            host_said("nodename nor servname provided, or not known"),
            DialRefused::NameNotFound,
        ),
        (
            host_said("Temporary failure in name resolution"),
            DialRefused::Unreachable,
        ),
        (
            beyond(DialCause::Name(NameFault::Unknown)),
            DialRefused::NameNotFound,
        ),
        (
            beyond(DialCause::Name(NameFault::Unanswered)),
            DialRefused::Unreachable,
        ),
        (beyond(DialCause::Refused), DialRefused::Refused),
        (beyond(DialCause::ConnectSilent), DialRefused::Unreachable),
        (
            DialError::I2p(Fault::Name(I2pName::Unknown)),
            DialRefused::NameNotFound,
        ),
        (DialError::I2p(Fault::NotReady), DialRefused::RouteDown),
    ] {
        assert_eq!(refused(&error), expected, "{error:?}");
    }
}
