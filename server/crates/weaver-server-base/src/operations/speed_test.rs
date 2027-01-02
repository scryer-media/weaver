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

impl LeaseRefusal {
    /// The name an answer gives it. Released names are API: never rename,
    /// reuse or repurpose one.
    pub const fn code(self) -> &'static str {
        match self {
            Self::OutOfService => "OUT_OF_SERVICE",
            Self::TooFewConnections { .. } => "TOO_FEW_CONNECTIONS",
        }
    }

    /// What a client's sentence for the refused lease of `server` may name.
    /// `reason` is deprecated for `reasonCode` and the numbers beside it: a
    /// param has no place for the schema to say so.
    pub fn params(self, server: u32, name: &str) -> weaver_json::Value {
        match self {
            Self::OutOfService => weaver_json::json!({
                "serverId": server,
                "name": name,
                "reasonCode": self.code(),
                "reason": self.to_string(),
            }),
            Self::TooFewConnections {
                configured,
                planned,
            } => weaver_json::json!({
                "serverId": server,
                "name": name,
                "reasonCode": self.code(),
                "configured": configured,
                "planned": planned,
                "reason": self.to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::LeaseRefusal;

    #[test]
    fn a_refused_lease_is_named_beside_its_sentence() {
        assert_eq!(
            LeaseRefusal::OutOfService.params(2, "Primary"),
            weaver_json::json!({
                "serverId": 2,
                "name": "Primary",
                "reasonCode": "OUT_OF_SERVICE",
                "reason": "its health tracker has it out of service",
            })
        );
        assert_eq!(
            LeaseRefusal::TooFewConnections {
                configured: 4,
                planned: 20,
            }
            .params(2, "Primary"),
            weaver_json::json!({
                "serverId": 2,
                "name": "Primary",
                "reasonCode": "TOO_FEW_CONNECTIONS",
                "configured": 4,
                "planned": 20,
                "reason": "it has 4 connections, fewer than the 20 the run planned",
            })
        );
    }
}
