// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Allow a direct, unsolicited test to arrive before opening a NAT mapping.
const WAIT_FOR_FIVE: Duration = Duration::from_secs(4);

/// The relay's network: an IPv4 /16 or an IPv6 /32.
fn relay_prefix(ip: IpAddr) -> [u8; 5] {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            let [a, b, ..] = ip.octets();
            [4, a, b, 0, 0]
        }
        IpAddr::V6(ip) => {
            let [a, b, c, d, ..] = ip.octets();
            [6, a, b, c, d]
        }
    }
}

/// One test that could move the published endpoint. A second, through
/// a relay of another router in another network, must agree with it.
#[derive(Clone, Copy)]
pub(super) struct Vote {
    relay: RouterHash,
    prefix: [u8; 5],
    observed: SocketAddr,
    until: Instant,
}

#[derive(Clone, Copy)]
pub(super) struct Trial {
    via: RouterHash,
    relay: SocketAddr,
    // The directory admission sequence when message 1 was sent.
    since: u64,
    request: PeerTest,
    helper: Option<Peer>,
    early: Option<(SocketAddr, PeerTest)>,
    send_after: Option<Instant>,
    sent: bool,
    reachable: bool,
}

impl Trial {
    pub(super) fn involves(&self, peer: RouterHash) -> bool {
        self.via == peer || self.helper.is_some_and(|p| p.hash == peer)
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.send_after
    }

    fn validate(&self, from: SocketAddr, test: PeerTest, local: RouterHash) -> Result<()> {
        let helper = self.helper.ok_or(Error::Unexpected)?;
        if helper.endpoint != Some(from) || self.request.address != test.address {
            return Err(Error::Address);
        }
        // The public intro key does not authenticate the source. Require
        // the helper's signature for a positive inbound result. A Java
        // message 7 can be unsigned and can only confirm a solicited reply.
        if test.message == PeerTestMessage::Probe || test.signature.is_some() {
            test.verify(&helper.public, self.via, Some(local))?;
        }
        Ok(())
    }

    pub(super) fn send_six(&mut self, env: &mut impl Env, clock: Clock) -> Result<Action> {
        if self.sent {
            return Err(Error::Unexpected);
        }
        let helper = self.helper.ok_or(Error::Unexpected)?;
        let to = helper.endpoint.ok_or(Error::Address)?;
        let action = Action::probe(
            env,
            helper,
            to,
            2,
            &[
                Block::DateTime(clock.wall),
                Block::Address(to),
                Block::PeerTest(PeerTest {
                    message: PeerTestMessage::ProbeReply,
                    ..self.request
                }),
            ],
        )?;
        self.sent = true;
        self.send_after = None;
        Ok(action)
    }
}

impl Controller {
    /// The endpoint moves only when the helper was in the directory before
    /// the test began, sits in another network than its relay, and two such
    /// tests through relays in two networks agree.
    fn vote(&mut self, now: Instant, trial: &Trial, observed: SocketAddr) {
        let Some(helper) = trial.helper else { return };
        let prefix = relay_prefix(trial.relay.ip());
        let independent = helper
            .endpoint
            .is_some_and(|addr| relay_prefix(addr.ip()) != prefix);
        let known = helper.admitted.is_some_and(|at| at < trial.since);
        if !known || !independent {
            return;
        }
        match self.vote.take() {
            Some(first)
                if first.until > now
                    && first.observed == observed
                    && first.relay != trial.via
                    && first.prefix != prefix =>
            {
                self.confirmed = Some(observed);
            }
            Some(first) if first.until > now && first.observed == observed => {
                self.vote = Some(first);
            }
            _ => {
                self.vote = Some(Vote {
                    relay: trial.via,
                    prefix,
                    observed,
                    until: now + VOTE_LIFETIME,
                });
            }
        }
    }

    /// `since` is the directory's admission sequence now: a helper whose
    /// record is admitted later cannot move the endpoint.
    pub fn begin_test(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        via: Session,
        observed: SocketAddr,
        since: u64,
    ) -> Result<Vec<Action>> {
        let clock = self.clock(env, generation)?;
        self.established(via)?;
        self.endpoint(observed)?;
        if self
            .pending
            .values()
            .any(|p| matches!(p.role, Role::Request(_)) && p.until > clock.now)
        {
            return Err(Error::Full);
        }
        let nonce = u32::from_be_bytes(random(env));
        self.fresh_nonce(clock.now, nonce)?;
        let request = PeerTest {
            message: PeerTestMessage::Request,
            code: PeerTestCode::Accept,
            router: None,
            nonce,
            timestamp: clock.wall,
            address: observed,
            signature: None,
        }
        .sign(&self.seed, via.peer.hash, None)?;
        let trial = Trial {
            via: via.peer.hash,
            relay: via.remote,
            since,
            request,
            helper: None,
            early: None,
            send_after: None,
            sent: false,
            reachable: false,
        };
        self.remember(clock.now, nonce, Some(Role::Request(trial)));
        Ok(vec![Action::send(via.peer.hash, Block::PeerTest(request))])
    }

    pub(super) fn peer_test(
        &mut self,
        env: &mut impl Env,
        clock: Clock,
        from: Session,
        test: PeerTest,
        other: Option<Peer>,
    ) -> Result<Vec<Action>> {
        clock.fresh(test.timestamp)?;
        // Bob takes message 1 and Charlie message 2; 3 and 4 carry an answer
        // back. 5 to 7 travel out of session only.
        let bob = match test.message {
            PeerTestMessage::Request => true,
            PeerTestMessage::Forward => false,
            PeerTestMessage::CharlieAnswer => {
                self.endpoint(test.address)?;
                return self.forward_agreement(clock, from.peer, test);
            }
            PeerTestMessage::Answer => {
                self.endpoint(test.address)?;
                return self.agreement(env, clock, from.peer, test, other);
            }
            PeerTestMessage::Probe | PeerTestMessage::ProbeReply | PeerTestMessage::ProbeResult => {
                self.endpoint(test.address)?;
                return Err(Error::Packet);
            }
        };
        let result = match self.endpoint(test.address) {
            Err(e) => Err(e),
            Ok(()) if bob => self.forward_test(clock, from, test, other),
            Ok(()) => self.answer_test(env, clock, from.peer, test, other),
        };
        let error = match result {
            Ok(actions) => return Ok(actions),
            Err(error) => error,
        };
        let code = match error {
            Error::Address | Error::Endpoint(_) if bob => PeerTestCode::BobUnsupportedAddress,
            Error::Address | Error::Endpoint(_) => PeerTestCode::CharlieUnsupportedAddress,
            Error::Signature if bob => PeerTestCode::BobSignature,
            Error::Signature => PeerTestCode::CharlieSignature,
            Error::Full if bob => PeerTestCode::BobLimit,
            Error::Full => PeerTestCode::CharlieLimit,
            Error::Unexpected if !bob && other.is_none() => PeerTestCode::CharlieAliceUnknown,
            Error::Unexpected
            | Error::Route
            | Error::Packet
            | Error::Expired
            | Error::Budget(_) => {
                return Err(error);
            }
        };
        match self.fresh_nonce(clock.now, test.nonce) {
            Ok(()) => self.remember(clock.now, test.nonce, None),
            Err(Error::Full) => {}
            Err(e) => return Err(e),
        }
        let reject = if bob {
            PeerTest {
                message: PeerTestMessage::Answer,
                code,
                router: Some(RouterHash::new([0; 32])),
                ..test
            }
        } else {
            let initiator = test.router.ok_or(Error::Packet)?;
            PeerTest {
                message: PeerTestMessage::CharlieAnswer,
                code,
                router: None,
                timestamp: clock.wall,
                ..test
            }
            .sign(&self.seed, from.peer.hash, Some(initiator))?
        };
        Ok(vec![Action::send(from.peer.hash, Block::PeerTest(reject))])
    }

    fn forward_test(
        &mut self,
        clock: Clock,
        from: Session,
        test: PeerTest,
        other: Option<Peer>,
    ) -> Result<Vec<Action>> {
        if from.remote != test.address || test.code != PeerTestCode::Accept || test.router.is_some()
        {
            return Err(Error::Address);
        }
        self.fresh_nonce(clock.now, test.nonce)?;
        test.verify(&from.peer.public, self.local, None)?;
        let Some(helper) = other else {
            self.remember(clock.now, test.nonce, None);
            let reject = PeerTest {
                message: PeerTestMessage::Answer,
                code: PeerTestCode::BobNoCharlie,
                router: Some(RouterHash::new([0; 32])),
                ..test
            };
            return Ok(vec![Action::send(from.peer.hash, Block::PeerTest(reject))]);
        };
        self.distinct(helper, from.peer.hash)?;
        self.endpoint(helper.endpoint.ok_or(Error::Address)?)?;
        let initiator = from.peer.hash;
        self.remember(
            clock.now,
            test.nonce,
            Some(Role::ForwardTest {
                initiator,
                helper,
                observed: test.address,
            }),
        );
        let second = PeerTest {
            message: PeerTestMessage::Forward,
            router: Some(initiator),
            ..test
        };
        Ok(vec![Action::Control {
            to: helper.hash,
            record: Some(initiator),
            block: Block::PeerTest(second),
        }])
    }

    fn answer_test(
        &mut self,
        env: &mut impl Env,
        clock: Clock,
        via: Peer,
        test: PeerTest,
        other: Option<Peer>,
    ) -> Result<Vec<Action>> {
        let initiator = other
            .filter(|peer| Some(peer.hash) == test.router)
            .ok_or(Error::Unexpected)?;
        self.distinct(initiator, via.hash)?;
        self.fresh_nonce(clock.now, test.nonce)?;
        if test.code != PeerTestCode::Accept
            || initiator
                .endpoint
                .is_some_and(|addr| addr.ip() != test.address.ip())
        {
            return Err(Error::Address);
        }
        test.verify(&initiator.public, via.hash, None)?;
        self.punch(clock.now, test.address)?;
        let agreement = PeerTest {
            message: PeerTestMessage::CharlieAnswer,
            router: None,
            timestamp: clock.wall,
            ..test
        }
        .sign(&self.seed, via.hash, Some(initiator.hash))?;
        let five = PeerTest {
            message: PeerTestMessage::Probe,
            ..agreement
        };
        let probe = Action::probe(
            env,
            initiator,
            test.address,
            2,
            &[Block::DateTime(clock.wall), Block::PeerTest(five)],
        )?;
        self.remember(
            clock.now,
            test.nonce,
            Some(Role::Answer {
                initiator,
                request: test,
                agreement,
            }),
        );
        self.vouched = Some(initiator.hash);
        Ok(vec![
            Action::send(via.hash, Block::PeerTest(agreement)),
            probe,
        ])
    }

    fn forward_agreement(
        &mut self,
        clock: Clock,
        from: Peer,
        test: PeerTest,
    ) -> Result<Vec<Action>> {
        let Role::ForwardTest {
            initiator,
            helper,
            observed,
        } = self.role(clock.now, test.nonce)?
        else {
            return Err(Error::Unexpected);
        };
        if helper.hash != from.hash || test.address != observed || test.code.from_bob() {
            return Err(Error::Unexpected);
        }
        test.verify(&helper.public, self.local, Some(initiator))?;
        self.pending.remove(&test.nonce);
        let fourth = PeerTest {
            message: PeerTestMessage::Answer,
            router: Some(helper.hash),
            ..test
        };
        Ok(vec![Action::Control {
            to: initiator,
            record: (test.code == PeerTestCode::Accept).then_some(helper.hash),
            block: Block::PeerTest(fourth),
        }])
    }

    fn agreement(
        &mut self,
        env: &mut impl Env,
        clock: Clock,
        from: Peer,
        test: PeerTest,
        other: Option<Peer>,
    ) -> Result<Vec<Action>> {
        let Role::Request(mut trial) = self.role(clock.now, test.nonce)? else {
            return Err(Error::Unexpected);
        };
        if trial.via != from.hash || trial.helper.is_some() || test.address != trial.request.address
        {
            return Err(Error::Unexpected);
        }
        if test.code != PeerTestCode::Accept {
            // Rejections arrive over the authenticated link and never
            // establish reachability or cause a datagram to be emitted.
            self.pending.remove(&test.nonce);
            return Ok(Vec::new());
        }
        let helper = other
            .filter(|peer| Some(peer.hash) == test.router)
            .ok_or(Error::Unexpected)?;
        self.distinct(helper, from.hash)?;
        self.endpoint(helper.endpoint.ok_or(Error::Address)?)?;
        test.verify(&helper.public, from.hash, Some(self.local))?;
        trial.helper = Some(helper);
        self.vouched = Some(helper.hash);
        trial.send_after = Some(clock.now + WAIT_FOR_FIVE);
        let mut actions = Vec::new();
        if let Some((source, early)) = trial.early.take()
            && trial.validate(source, early, self.local).is_ok()
        {
            trial.reachable = true;
            actions.push(trial.send_six(env, clock)?);
            self.status = Status::Reachable;
            actions.push(Action::Status(self.status));
        }
        self.pending.get_mut(&test.nonce).unwrap().role = Role::Request(trial);
        Ok(actions)
    }

    pub(super) fn test_probe(
        &mut self,
        env: &mut impl Env,
        clock: Clock,
        from: SocketAddr,
        reported: Option<SocketAddr>,
        test: PeerTest,
    ) -> Result<Vec<Action>> {
        clock.fresh(test.timestamp)?;
        let role = self.role(clock.now, test.nonce)?;
        match test.message {
            PeerTestMessage::Probe => {
                let Role::Request(mut trial) = role else {
                    return Err(Error::Unexpected);
                };
                if trial.sent || test.address != trial.request.address {
                    return Err(Error::Unexpected);
                }
                if test.signature.is_none() {
                    return Err(Error::Signature);
                }
                let mut actions = Vec::new();
                if trial.helper.is_some() {
                    trial.validate(from, test, self.local)?;
                    trial.reachable = true;
                    actions.push(trial.send_six(env, clock)?);
                    self.status = Status::Reachable;
                    actions.push(Action::Status(self.status));
                } else {
                    // Keep at most one early arrival. It cannot trigger any
                    // action until the signed in-session agreement arrives.
                    trial.early = Some((from, test));
                }
                self.pending.get_mut(&test.nonce).unwrap().role = Role::Request(trial);
                Ok(actions)
            }
            PeerTestMessage::ProbeReply => {
                let Role::Answer {
                    initiator,
                    request,
                    agreement,
                } = role
                else {
                    return Err(Error::Unexpected);
                };
                if request.address.ip() != from.ip() || request.address != test.address {
                    return Err(Error::Address);
                }
                // Java sends 6 without a signature. Other peers may echo
                // either participant's signed fields from the same test.
                if test.signature.is_some()
                    && ![request, agreement].iter().any(|signed| {
                        signed.signature == test.signature && signed.timestamp == test.timestamp
                    })
                {
                    return Err(Error::Signature);
                }
                let seven = PeerTest {
                    message: PeerTestMessage::ProbeResult,
                    ..agreement
                };
                let reply = Action::probe(
                    env,
                    initiator,
                    from,
                    2,
                    &[
                        Block::DateTime(clock.wall),
                        Block::Address(from),
                        Block::PeerTest(seven),
                    ],
                )?;
                self.pending.remove(&test.nonce);
                Ok(vec![reply])
            }
            PeerTestMessage::ProbeResult => {
                let Role::Request(trial) = role else {
                    return Err(Error::Unexpected);
                };
                if !trial.sent {
                    return Err(Error::Unexpected);
                }
                trial.validate(from, test, self.local)?;
                let observed = reported.ok_or(Error::Address)?;
                self.endpoint(observed)?;
                self.pending.remove(&test.nonce);
                // The unsolicited probe proves inbound reachability. Only
                // adopt an endpoint after the helper independently reports
                // the same address and port as the original session.
                if trial.reachable && observed == trial.request.address {
                    self.vote(clock.now, &trial, observed);
                    self.status = Status::Reachable;
                    return Ok(Vec::new());
                }
                self.vote = None;
                self.status = if observed.port() == trial.request.address.port() {
                    Status::Firewalled
                } else {
                    Status::Symmetric
                };
                Ok(vec![Action::Status(self.status)])
            }
            // 1 to 4 travel in session only.
            PeerTestMessage::Request
            | PeerTestMessage::Forward
            | PeerTestMessage::CharlieAnswer
            | PeerTestMessage::Answer => Err(Error::Unexpected),
        }
    }
}
