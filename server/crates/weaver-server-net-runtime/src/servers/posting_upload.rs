// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Posting's uploads under the egresses' policy: one rate and one count per
// egress, the ones seeding's uploads are held to and charged to.

use std::sync::{Arc, Weak};

use weaver_nntp::upload::{UploadChange, UploadGrant, UploadHold, UploadHoldCode, UploadPolicy};
use weaver_server_net::bandwidth::limits::{Direction, QuotaState, lower};

use super::transfer_policy::ServerTransferPolicyRegistry;
use crate::proxies::EgressLimitChanges;

pub struct PostingUploadPolicy {
    policy: Weak<ServerTransferPolicyRegistry>,
}

impl PostingUploadPolicy {
    pub fn new(policy: &Arc<ServerTransferPolicyRegistry>) -> Arc<Self> {
        Arc::new(Self {
            policy: Arc::downgrade(policy),
        })
    }
}

impl UploadPolicy for PostingUploadPolicy {
    // Past either upload cap an egress holds posting rather than trickle
    // it, and a limit of zero, the egress's or the global one, holds it too.
    fn admit(&self, egress: u32) -> Result<UploadGrant, UploadHold> {
        let Some(policy) = self.policy.upgrade() else {
            return Ok(UploadGrant::default());
        };
        let posting = policy.posting_upload();
        let hold = |code| UploadHold {
            code,
            egress: posting.name(egress),
        };
        if policy
            .egress_quota_states(egress)
            .is_some_and(|states| states.upload != QuotaState::Normal)
        {
            return Err(hold(UploadHoldCode::Quota));
        }
        let rate = policy.egress_rate(egress, Direction::Upload, None, None);
        let global = posting.global_grant();
        if rate == Some(0) || global == Some(0) {
            return Err(hold(UploadHoldCode::LimitZero));
        }
        Ok(UploadGrant {
            egress: lower(rate, posting.egress_grant(egress)),
            global,
        })
    }

    fn charge(&self, egress: u32, bytes: u64) {
        let Some(policy) = self.policy.upgrade() else {
            return;
        };
        policy.record_egress_upload(egress, bytes);
        policy.posting_upload().charge(egress, bytes);
    }

    fn lane(&self, egress: u32, opened: bool) {
        if let Some(policy) = self.policy.upgrade() {
            policy.posting_upload().lane(egress, opened);
        }
    }

    fn article(&self, egress: u32, started: bool) {
        if let Some(policy) = self.policy.upgrade() {
            policy.posting_upload().article(egress, started);
        }
    }

    // The egresses' own changes, and posting's global grant opening or
    // closing.
    fn changes(&self) -> UploadChange {
        let Some(policy) = self.policy.upgrade() else {
            return Box::pin(std::future::pending());
        };
        let mut limits = EgressLimitChanges::new(
            policy.subscribe_changes(),
            policy.subscribe_capacity_changes(),
            policy.subscribe_quota_changes(),
        );
        let mut grants = policy.posting_upload().subscribe();
        Box::pin(async move {
            let rang = tokio::select! {
                rang = limits.changed() => rang,
                rang = grants.changed() => rang.is_ok(),
            };
            // A signal whose sender is gone never rings again.
            if !rang {
                std::future::pending::<()>().await;
            }
        })
    }
}
