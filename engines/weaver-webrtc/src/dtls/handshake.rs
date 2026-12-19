// SPDX-License-Identifier: GPL-3.0-or-later
//! The two handshake paths converge only after the peer has proved possession
//! of the signing key in the pinned leaf. Only Finished can release the keys.

use std::mem;

use aws_lc_rs::{agreement, constant_time, digest, tls_prf};
use zeroize::Zeroizing;

use super::{
    Error, Identity, Role, hello,
    identity::PeerKey,
    record::{CCS, HANDSHAKE, Keys, LEGACY, VERSION},
    wire::*,
};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct Flight {
    pub records: Vec<(u8, Zeroizing<Vec<u8>>)>,
    pub cursor: usize,
    pub offset: usize,
    // Furthest position sent in this flight, even across a partial retry.
    pub sent: (usize, usize),
}

impl Flight {
    pub fn clear(&mut self) {
        self.records.clear();
        self.rewind();
        self.sent = (0, 0);
    }

    pub fn rewind(&mut self) {
        self.cursor = 0;
        self.offset = 0;
    }
}

struct Starting {
    identity: Identity,
    pin: [u8; 32],
    random: [u8; 32],
}

struct Randoms {
    client: [u8; 32],
    server: [u8; 32],
}

impl Randoms {
    fn parameters(&self, params: &[u8]) -> digest::Digest {
        let mut d = digest::Context::new(&digest::SHA256);
        d.update(&self.client);
        d.update(&self.server);
        d.update(params);
        d.finish()
    }

    fn master(
        self,
        key: agreement::PrivateKey,
        peer: &[u8],
        hash: digest::Digest,
    ) -> Result<Master, Error> {
        let public = agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, peer);
        #[cfg(test)]
        let _probe = crate::budget::work::measure(|w| &mut w.agree);
        let secret = agreement::agree(&key, public, Error::Crypto, |raw| {
            let premaster = tls_prf::Secret::new(&tls_prf::P_SHA256, raw)?;
            Ok(premaster.derive(b"extended master secret", hash.as_ref(), 48)?)
        })?;
        Ok(Master {
            randoms: self,
            secret,
        })
    }
}

struct Master {
    randoms: Randoms,
    secret: tls_prf::Secret,
}

impl Master {
    fn authenticated(self, role: Role) -> Result<Waiting, Error> {
        let keys = Keys::derive(
            role,
            &self.secret,
            &self.randoms.client,
            &self.randoms.server,
        )?;
        Ok(Waiting {
            role,
            secret: self.secret,
            keys,
        })
    }
}

struct Waiting {
    role: Role,
    secret: tls_prf::Secret,
    keys: Keys,
}

impl Waiting {
    fn verify_data(&self, role: Role, transcript: &Transcript) -> Result<tls_prf::Secret, Error> {
        let label = match role {
            Role::Client => b"client finished",
            Role::Server => b"server finished",
        };
        let prf = tls_prf::Secret::new(&tls_prf::P_SHA256, self.secret.as_ref())?;
        Ok(prf.derive(label, transcript.hash().as_ref(), 12)?)
    }

    fn send(&self, transcript: &mut Transcript, flight: &mut Flight) -> Result<(), Error> {
        let data = self.verify_data(self.role, transcript)?;
        flight.records.push((CCS, Zeroizing::new(vec![1])));
        transcript.send(flight, FINISHED, data.as_ref());
        Ok(())
    }
}

struct Transcript {
    digest: digest::Context,
    seq: u16,
}

impl Transcript {
    fn hash(&self) -> digest::Digest {
        #[cfg(test)]
        let _probe = crate::budget::work::measure(|w| &mut w.transcript);
        self.digest.clone().finish()
    }

    fn receive(&mut self, kind: u8, seq: u16, bytes: &[u8]) {
        self.digest.update(&message_header(kind, seq, bytes.len()));
        self.digest.update(bytes);
    }

    fn send(&mut self, flight: &mut Flight, kind: u8, bytes: &[u8]) {
        let mut message = Zeroizing::new(Vec::with_capacity(12 + bytes.len()));
        message.extend_from_slice(&message_header(kind, self.seq, bytes.len()));
        message.extend_from_slice(bytes);
        self.seq += 1;
        self.digest.update(&message);
        // Cache the canonical message. Each send fragments it to the path MTU.
        flight.records.push((HANDSHAKE, message));
    }
}

struct ClientProof {
    local: Identity,
    randoms: Randoms,
    ephemeral: [u8; 65],
}

impl ClientProof {
    fn send(self, transcript: &mut Transcript, flight: &mut Flight) -> Result<Waiting, Error> {
        flight.clear();
        transcript.send(flight, CERTIFICATE, &certificate(&self.local));
        let key = agreement::PrivateKey::generate(&agreement::ECDH_P256)?;
        let mut exchange = vec![65];
        exchange.extend_from_slice(key.compute_public_key()?.as_ref());
        transcript.send(flight, CLIENT_EXCHANGE, &exchange);
        // EMS covers the transcript up to and including ClientKeyExchange.
        let hash = transcript.hash();
        let master = self.randoms.master(key, &self.ephemeral, hash)?;
        let signature = self.local.sign(&hash)?;
        let mut verify = Vec::new();
        put_signature(&mut verify, signature.as_ref());
        transcript.send(flight, CERTIFICATE_VERIFY, &verify);
        let waiting = master.authenticated(Role::Client)?;
        waiting.send(transcript, flight)?;
        Ok(waiting)
    }
}

struct ServerExchange {
    key: agreement::PrivateKey,
    randoms: Randoms,
}

impl ServerExchange {
    fn send(
        start: Starting,
        hello: hello::Hello,
        transcript: &mut Transcript,
        flight: &mut Flight,
    ) -> Result<Self, Error> {
        flight.clear();
        transcript.send(
            flight,
            SERVER_HELLO,
            &hello::server(&start.random, &hello.response),
        );
        transcript.send(flight, CERTIFICATE, &certificate(&start.identity));
        let randoms = Randoms {
            client: hello.random,
            server: start.random,
        };
        let key = agreement::PrivateKey::generate(&agreement::ECDH_P256)?;
        let mut message = vec![3, 0, 23, 65];
        message.extend_from_slice(key.compute_public_key()?.as_ref());
        let signature = start.identity.sign(&randoms.parameters(&message))?;
        put_signature(&mut message, signature.as_ref());
        transcript.send(flight, SERVER_EXCHANGE, &message);
        // ecdsa_sign, ecdsa_secp256r1_sha256, no CA names.
        transcript.send(flight, CERTIFICATE_REQUEST, &[1, 64, 0, 2, 4, 3, 0, 0]);
        transcript.send(flight, SERVER_DONE, &[]);
        Ok(Self { key, randoms })
    }
}

enum Client {
    Hello(Starting),
    Certificate(Identity, Randoms, [u8; 32]),
    Exchange(Identity, Randoms, PeerKey),
    Request(ClientProof),
    Done(ClientProof),
}

enum Server {
    Hello(Starting),
    Certificate(ServerExchange, [u8; 32]),
    Exchange(ServerExchange, PeerKey),
    Proof(Master, PeerKey),
}

enum Step {
    Client(Client),
    Server(Server),
    Finished(Box<Waiting>),
    End,
}

pub(super) struct Handshake {
    step: Step,
    transcript: Transcript,
    pub fragments: Fragments,
    pub changed: bool,
}

impl Handshake {
    pub fn new(
        role: Role,
        identity: Identity,
        pin: [u8; 32],
        random: [u8; 32],
        flight: &mut Flight,
    ) -> Self {
        let start = Starting {
            identity,
            pin,
            random,
        };
        let mut transcript = Transcript {
            digest: digest::Context::new(&digest::SHA256),
            seq: 0,
        };
        let step = match role {
            Role::Client => {
                transcript.send(flight, CLIENT_HELLO, &hello::client(&random, &[]));
                Step::Client(Client::Hello(start))
            }
            Role::Server => Step::Server(Server::Hello(start)),
        };
        Self {
            step,
            transcript,
            fragments: Fragments::default(),
            changed: false,
        }
    }

    pub fn pending_keys(&mut self) -> Option<&mut Keys> {
        match &mut self.step {
            Step::Finished(waiting) => Some(&mut waiting.keys),
            _ => None,
        }
    }

    pub fn advance(
        &mut self,
        flight: &mut Flight,
        kind: u8,
        seq: u16,
        body: &[u8],
    ) -> Result<Option<Keys>, Error> {
        let tx = &mut self.transcript;
        // CertificateVerify and Finished cover the transcript before their own header.
        if !matches!(kind, VERIFY_REQUEST | CERTIFICATE_VERIFY | FINISHED) {
            tx.receive(kind, seq, body);
        }
        self.step = match (mem::replace(&mut self.step, Step::End), kind) {
            (Step::Client(Client::Hello(start)), VERIFY_REQUEST) => {
                let mut request = Reader(body);
                let version = request.take(2)?;
                let cookie = request.vec8()?;
                request.end()?;
                if cookie.is_empty() || !(version == VERSION || version == LEGACY) {
                    return Err(Error::Negotiation);
                }
                // Fragments delivers the next sequence only. A server can
                // challenge again. Only the final ClientHello enters the
                // transcript, while message_seq keeps advancing.
                tx.digest = digest::Context::new(&digest::SHA256);
                flight.clear();
                tx.send(flight, CLIENT_HELLO, &hello::client(&start.random, cookie));
                Step::Client(Client::Hello(start))
            }
            (Step::Client(Client::Hello(start)), SERVER_HELLO) => {
                let hello = hello::parse(body, false)?;
                let randoms = Randoms {
                    client: start.random,
                    server: hello.random,
                };
                Step::Client(Client::Certificate(start.identity, randoms, start.pin))
            }
            (Step::Client(Client::Certificate(local, randoms, pin)), CERTIFICATE) => {
                Step::Client(Client::Exchange(local, randoms, peer_key(body, &pin)?))
            }
            (Step::Client(Client::Exchange(local, randoms, peer)), SERVER_EXCHANGE) => {
                let mut exchange = Reader(body);
                if exchange.take(3)? != [3, 0, 23] {
                    return Err(Error::Negotiation);
                }
                let ephemeral = point(exchange.vec8()?)?;
                peer.verify(&randoms.parameters(&body[..69]), signature(exchange.0)?)?;
                Step::Client(Client::Request(ClientProof {
                    local,
                    randoms,
                    ephemeral,
                }))
            }
            (Step::Client(Client::Request(proof)), CERTIFICATE_REQUEST) => {
                check_request(body)?;
                Step::Client(Client::Done(proof))
            }
            (Step::Client(Client::Done(proof)), SERVER_DONE) if body.is_empty() => {
                Step::Finished(Box::new(proof.send(tx, flight)?))
            }
            (Step::Server(Server::Hello(start)), CLIENT_HELLO) => {
                let pin = start.pin;
                let exchange = ServerExchange::send(start, hello::parse(body, true)?, tx, flight)?;
                Step::Server(Server::Certificate(exchange, pin))
            }
            (Step::Server(Server::Certificate(exchange, pin)), CERTIFICATE) => {
                Step::Server(Server::Exchange(exchange, peer_key(body, &pin)?))
            }
            (Step::Server(Server::Exchange(exchange, peer)), CLIENT_EXCHANGE) => {
                let mut input = Reader(body);
                let ephemeral = point(input.vec8()?)?;
                input.end()?;
                let master = exchange
                    .randoms
                    .master(exchange.key, &ephemeral, tx.hash())?;
                Step::Server(Server::Proof(master, peer))
            }
            (Step::Server(Server::Proof(master, peer)), CERTIFICATE_VERIFY) => {
                peer.verify(&tx.hash(), signature(body)?)?;
                tx.receive(kind, seq, body);
                Step::Finished(Box::new(master.authenticated(Role::Server)?))
            }
            (Step::Finished(waiting), FINISHED) if self.changed => {
                let opposite = match waiting.role {
                    Role::Client => Role::Server,
                    Role::Server => Role::Client,
                };
                let expected = waiting.verify_data(opposite, tx)?;
                if constant_time::verify_slices_are_equal(expected.as_ref(), body).is_err() {
                    // The keys stay, so the fatal alert can be sealed.
                    self.step = Step::Finished(waiting);
                    return Err(Error::Finished);
                }
                flight.clear();
                if waiting.role == Role::Server {
                    tx.receive(kind, seq, body);
                    waiting.send(tx, flight)?;
                }
                return Ok(Some(waiting.keys));
            }
            (step, _) => {
                self.step = step;
                return Err(Error::Unexpected);
            }
        };
        Ok(None)
    }
}

fn point(bytes: &[u8]) -> Result<[u8; 65], Error> {
    if bytes.first() != Some(&4) {
        return Err(Error::Negotiation);
    }
    bytes.try_into().map_err(|_| Error::Length)
}

fn certificate(identity: &Identity) -> Vec<u8> {
    let mut leaf = Vec::new();
    put24(&mut leaf, identity.certificate());
    let mut body = Vec::new();
    put24(&mut body, &leaf);
    body
}

fn peer_key(body: &[u8], pin: &[u8; 32]) -> Result<PeerKey, Error> {
    let mut message = Reader(body);
    let mut chain = Reader(message.vec24()?);
    message.end()?;
    if chain.0.is_empty() {
        return Err(Error::Certificate);
    }
    let leaf = chain.vec24()?;
    while !chain.0.is_empty() {
        if chain.vec24()?.is_empty() {
            return Err(Error::Certificate);
        }
    }
    PeerKey::pinned(leaf, pin)
}

fn check_request(body: &[u8]) -> Result<(), Error> {
    let mut request = Reader(body);
    let types = request.vec8()?;
    let signatures = request.vec16()?;
    let mut names = Reader(request.vec16()?);
    request.end()?;
    while !names.0.is_empty() {
        if names.vec16()?.is_empty() {
            return Err(Error::Certificate);
        }
    }
    if !types.contains(&64)
        || !signatures.len().is_multiple_of(2)
        || !signatures.as_chunks::<2>().0.contains(&[4, 3])
    {
        return Err(Error::Negotiation);
    }
    Ok(())
}

fn put_signature(message: &mut Vec<u8>, signature: &[u8]) {
    message.extend_from_slice(&[4, 3]);
    put16(message, signature);
}

fn signature(bytes: &[u8]) -> Result<&[u8], Error> {
    let mut input = Reader(bytes);
    if input.take(2)? != [4, 3] {
        return Err(Error::Negotiation);
    }
    let signature = input.vec16()?;
    input.end()?;
    Ok(signature)
}
