// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

/// Exactly one bounded copy leaves the link's frame or tunnel reassembly buffer.
pub struct Reply<H> {
    token: Weak<Pending>,
    generation: Generation,
    expires: u64,
    now_ms: u64,
    body: Body,
    charge: Charge,
    path: PhantomData<H>,
}

enum Body {
    Compressed(Vec<u8>),
    Referrals(Vec<RouterHash>),
}

/// A completed result can only be applied to its original directory and request.
/// No public accessor can extract a verified record to insert elsewhere.
pub struct Checked<H> {
    pub(super) token: Weak<Pending>,
    pub(super) generation: Generation,
    pub(super) expires: u64,
    pub(super) answer: Answer,
    _charge: Charge,
    _path: PhantomData<H>,
}

impl Handle {
    pub(super) fn live(&self, now_ms: u64) -> Result<Arc<Pending>> {
        let pending = self.token.upgrade().ok_or(Error::Unsolicited)?;
        if now_ms >= pending.expires {
            return Err(Error::Date);
        }
        if self.submitted {
            return Err(Error::Unsolicited);
        }
        Ok(pending)
    }

    pub(super) fn prepare<H>(
        &mut self,
        peer: Peer,
        header: Header,
        wire: &[u8],
        now_ms: u64,
    ) -> Result<Reply<H>> {
        let request = self.live(now_ms)?;
        if peer.generation != request.generation {
            return Err(Error::Route);
        }
        if peer.hash != request.peer {
            return Err(Error::Unsolicited);
        }
        let message = Message::parse(header, wire, header.size() + usize::from(u16::MAX))
            .map_err(|_| Error::Record)?;
        let expires = request
            .expires
            .min(weaver_i2p_proto::i2np::deadline_ms(message.expiration_ms).saturating_add(1));
        if now_ms >= expires {
            return Err(Error::Date);
        }
        let bytes = message.payload;
        if !bytes.starts_with(request.target.as_bytes()) {
            return Err(Error::Unsolicited);
        }
        let (body, charge) = match message.kind {
            MessageType::DatabaseStore if bytes[32] & 0x0f == 0 => {
                // Retain the output credit across worker completion until the
                // owning directory consumes or discards this result.
                let charge = request
                    .budget
                    .charge(Class::Directory, bytes.len() + ROUTER_INFO_MAX + 128)?;
                (Body::Compressed(bytes.to_vec()), charge)
            }
            MessageType::DatabaseSearchReply => {
                // The I2NP parser checked 32 + 1 + count*32 + 32 exactly.
                // The claimed sender is an additional consistency check only.
                let count = usize::from(bytes[32]);
                if count > MAX_RESULTS || !bytes.ends_with(request.peer.as_bytes()) {
                    return Err(Error::Unsolicited);
                }
                let charge = request.budget.charge(Class::Directory, count * 128 + 256)?;
                let mut peers = Vec::with_capacity(count);
                let mut seen = std::collections::HashSet::with_capacity(count);
                for &hash in bytes[33..].as_chunks::<32>().0.iter().take(count) {
                    let hash = RouterHash::new(hash);
                    if hash != request.peer && seen.insert(hash) {
                        peers.push(hash);
                    }
                }
                (Body::Referrals(peers), charge)
            }
            _ => return Err(Error::Unsolicited),
        };
        self.submitted = true;
        Ok(Reply {
            token: self.token.clone(),
            generation: request.generation,
            expires,
            now_ms,
            body,
            charge,
            path: PhantomData,
        })
    }
}

impl Reply<Tunnel> {
    pub(crate) async fn verify_wait(self, workers: &Workers) -> Result<Checked<Tunnel>> {
        self.verify_inner(workers, true).await
    }
}

impl<H> Reply<H> {
    /// No directory borrow is held across this await. Cancellation of the
    /// request, route or address invalidates even an already computed result.
    pub async fn verify(self, workers: &Workers) -> Result<Checked<H>> {
        self.verify_inner(workers, false).await
    }

    async fn verify_inner(self, workers: &Workers, wait: bool) -> Result<Checked<H>> {
        if self.token.upgrade().is_none() {
            return Err(Error::Unsolicited);
        }
        let (answer, charge) = match self.body {
            Body::Referrals(peers) => (Answer::Referrals(peers), self.charge),
            Body::Compressed(payload) => {
                let job = move || {
                    let message = Message {
                        kind: MessageType::DatabaseStore,
                        id: 0,
                        expiration_ms: self.expires,
                        payload: &payload,
                    };
                    let mut out = [0; ROUTER_INFO_MAX];
                    let verified = router_store::decode(&message, &mut out)
                        .and_then(|ri| ri.verify().map_err(|_| router_store::Error::InvalidRecord))
                        .map_err(|_| Error::Record)
                        .and_then(|ri| Verified::from_checked(ri, self.now_ms));
                    Ok(verified.map(|record| (Answer::Record(record), self.charge)))
                };
                let checked = if wait {
                    workers.run_wait(self.generation, 256 * 1024, job).await
                } else {
                    workers.run(self.generation, 256 * 1024, job).await
                }
                .map_err(|_| Error::Worker)?;
                if checked.generation != self.generation {
                    return Err(Error::Route);
                }
                checked.value?
            }
        };
        Ok(Checked {
            token: self.token,
            generation: self.generation,
            expires: self.expires,
            answer,
            _charge: charge,
            _path: self.path,
        })
    }
}
