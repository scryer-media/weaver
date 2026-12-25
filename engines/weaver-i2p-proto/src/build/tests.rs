// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::i2np::Header;
use crate::noise::NOISE_N;

impl Request {
    /// `finish_with_replies`, for a test that reads no codes.
    pub(super) fn finish(self, reply: &Message<'_>, now_ms: u64) -> Result<Vec<Layer>, Error> {
        self.finish_with_replies(reply, now_ms, &mut Replies::default())
    }
}

const NOW: u64 = 1_800_000_012;
const REPLY: u32 = 0x2345_6789;
const END: RouterHash = RouterHash::new([95; 32]);
const IN: Direction = Direction::Inbound {
    local: END,
    receive_id: 90,
};
const OUT: Direction = Direction::Outbound {
    gateway: END,
    tunnel_id: 90,
};

fn peer(index: usize) -> X25519 {
    X25519::new(&[index as u8 + 1; 32]).unwrap()
}

fn path(n: usize) -> Vec<Hop> {
    (0..n)
        .map(|i| Hop {
            hash: RouterHash::new([i as u8 + 10; 32]),
            receive_id: i as u32 + 1,
            public_key: peer(i).public_key().unwrap(),
        })
        .collect()
}

fn entropy() -> [u8; ENTROPY_LEN] {
    std::array::from_fn(|i| (i * 79 + 71) as u8)
}

fn message(kind: MessageType, payload: &[u8]) -> Message<'_> {
    Message {
        kind,
        id: REPLY,
        expiration_ms: (NOW + 20) * 1000,
        payload,
    }
}

fn decrypt(secret: X25519, input: &[u8]) -> (SymmetricState, Vec<u8>) {
    let (public, data) = input.split_first_chunk::<32>().unwrap();
    let mut state = SymmetricState::new(NOISE_N);
    state.mix_hash(&secret.public_key().unwrap());
    state.mix_hash(public);
    state.mix_key(&secret.agree(public).unwrap()[..]).unwrap();
    let mut plain = data.to_vec();
    state.decrypt_and_hash(&mut plain).unwrap();
    (state, plain)
}

// Exercise the onion from a peer's perspective, finding this peer's slot
// only by the exposed prefix and decrypting it with the peer's private key.
fn exchange(direction: Direction, n: usize, count: u8, status: u8) -> (Request, Vec<u8>) {
    exchange_codes(direction, n, count, &[status])
}

// `codes[i]` is what hop `i` replies; a hop past the end agrees.
fn exchange_codes(direction: Direction, n: usize, count: u8, codes: &[u8]) -> (Request, Vec<u8>) {
    let path = path(n);
    let (request, mut payload) =
        Request::create(&path, direction, NOW, REPLY, count, &entropy()).unwrap();
    let inbound = matches!(direction, Direction::Inbound { .. });
    assert_eq!(request.reply_id(), REPLY);
    assert_eq!(request.garlic_tag().is_none(), inbound);
    assert_eq!(payload.len(), 1 + usize::from(count) * 218);
    for (i, hop) in path.iter().enumerate() {
        let records = &mut payload[1..];
        let slot = records
            .as_chunks::<218>()
            .0
            .iter()
            .position(|record| record[..16] == hop.hash.as_bytes()[..16])
            .unwrap();
        let (state, body) = decrypt(peer(i), &records[218 * slot..][16..218]);
        let next = path.get(i + 1);
        assert_eq!(body.len(), 154);
        assert_eq!(body[..4], hop.receive_id.to_be_bytes());
        assert_eq!(body[4..8], next.map_or(90, |p| p.receive_id).to_be_bytes());
        assert_eq!(&body[8..40], next.map_or(END, |p| p.hash).as_bytes());
        let flag = if inbound && i == 0 {
            128
        } else if !inbound && next.is_none() {
            64
        } else {
            0
        };
        assert_eq!(body[40..44], [flag, 0, 0, 0]);
        assert_eq!(body[44..48], 30_000_000u32.to_be_bytes());
        assert_eq!(body[48..52], 600u32.to_be_bytes());
        assert_eq!(body[56..58], [0, 0]);
        if next.is_none() {
            assert_eq!(body[52..56], REPLY.to_be_bytes());
        } else {
            assert_ne!(body[52..56], REPLY.to_be_bytes());
        }
        let material = state.build_reply().unwrap();
        let key = material.last_chunk::<32>().unwrap();
        for (j, record) in records.as_chunks_mut::<218>().0.iter_mut().enumerate() {
            let mut iv = [0; 12];
            iv[4] = j as u8;
            if j == slot {
                let mut reply = vec![0; 202];
                reply[201] = codes.get(i).copied().unwrap_or(0);
                ChaChaPoly::new(key)
                    .unwrap()
                    .seal(iv, state.handshake_hash(), &mut reply)
                    .unwrap();
                record.copy_from_slice(&reply);
            } else {
                cipher::chacha20(key, &iv, 1, record).unwrap();
            }
        }
    }
    if inbound {
        assert!(
            payload[1..]
                .as_chunks::<218>()
                .0
                .iter()
                .any(|rec| rec[..16] == END.as_bytes()[..16])
        );
    }
    (request, payload)
}

#[test]
fn routes_through_all_hops_in_both_directions_and_ignores_cover_slots() {
    for count in 1..=8 {
        for dir in [IN, OUT] {
            let kind = match dir {
                Direction::Inbound { .. } => MessageType::ShortTunnelBuild,
                Direction::Outbound { .. } => MessageType::OutboundTunnelBuildReply,
            };
            let n = usize::from(count) - usize::from(matches!(dir, Direction::Inbound { .. }));
            if n == 0 {
                continue;
            }
            let (request, payload) = exchange(dir, n, count, 0);
            assert_eq!(
                request
                    .finish(&message(kind, &payload), NOW * 1000)
                    .unwrap()
                    .len(),
                n
            );
        }
    }
    let (request, payload) = exchange(IN, 3, 5, 0);
    assert_eq!(
        request
            .finish(
                &message(MessageType::ShortTunnelBuild, &payload),
                NOW * 1000
            )
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn inbound_requires_an_intact_creator_record_in_its_original_slot() {
    for count in [1, 4, 8] {
        let hops = path(usize::from(count));
        assert!(matches!(
            Request::create(&hops, IN, NOW, REPLY, count, &entropy()),
            Err(Error::InvalidPath)
        ));
    }
    // Modify only the creator slot after all real participants have
    // authenticated their replies. Cover prefix, public key and padding.
    for offset in [0, 15, 16, 47, 48, WIDTH - 1] {
        let (request, mut payload) = exchange(IN, 3, 5, 0);
        let creator = payload[1..]
            .as_chunks_mut::<WIDTH>()
            .0
            .iter_mut()
            .find(|slot| slot[..16] == END.as_bytes()[..16])
            .unwrap();
        creator[offset] ^= 1;
        let reply = message(MessageType::ShortTunnelBuild, &payload);
        assert!(matches!(
            request.finish(&reply, NOW * 1000),
            Err(Error::InvalidReply)
        ));
    }
}

#[test]
fn independent_key_schedule() {
    // RFC 7748 section 6.1 inputs. Expected outputs computed independently
    // by applying RFC 5869 HMAC-SHA256 to the published shared secret.
    let mut seed = entropy();
    hex::decode_to_slice(
        "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a",
        &mut seed[..32],
    )
    .unwrap();
    let mut path = path(1);
    hex::decode_to_slice(
        "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f",
        &mut path[0].public_key,
    )
    .unwrap();
    let (outbound, _) = Request::create(&path, OUT, NOW, REPLY, 1, &seed).unwrap();
    let (inbound, _) = Request::create(&path, IN, NOW, REPLY, 2, &seed).unwrap();
    let endpoint = &outbound.hops[0];
    let garlic = outbound.garlic.as_ref().unwrap();
    assert_eq!(
        hex::encode(&endpoint.reply_key[..]),
        "1c38eb7be5b4e9914bf42c9758a2705d74007d87d131ab2023535fe011bffea2"
    );
    assert_eq!(
        hex::encode(&endpoint.layer.layer_key[..]),
        "d2a0ef17f79f7591ff292e7a344ea0425cdb7f7127e5d33525f63e534239c450"
    );
    assert_eq!(
        hex::encode(&endpoint.layer.iv_key[..]),
        "9ee7c1d676a14039cf887972ebc7731771bf7c2a652dddc1eb5ba2dd30ad12ab"
    );
    assert_eq!(
        hex::encode(&inbound.hops[0].layer.iv_key[..]),
        "78cd1ee18f4ffb87621f7fc21ba32e92404d798e90b5d6bb51f085be5cce7130"
    );
    assert_eq!(hex::encode(&garlic.tag[..]), "5d9185c616ac094d");
    assert_eq!(
        hex::encode(&garlic.key[..]),
        "569659b91eb981bb1d18a173ebce89111b60624b9693bb0d66ece26fa0a969ff"
    );
}

#[test]
fn a_refused_reply_reports_every_hops_code() {
    let kind = MessageType::OutboundTunnelBuildReply;
    let (request, payload) = exchange_codes(OUT, 3, 4, &[30, 0, 50]);
    let mut replies = Replies::default();
    assert_eq!(
        request
            .finish_with_replies(&message(kind, &payload), NOW * 1000, &mut replies)
            .err(),
        Some(Error::Rejected {
            hop: 0,
            code: Code::Bandwidth
        })
    );
    assert_eq!(
        replies.iter().collect::<Vec<_>>(),
        [(0, Code::Bandwidth), (1, Code::Agree), (2, Code::Critical)]
    );
    // A reply with a slot that fails to authenticate reports no codes.
    let (request, mut payload) = exchange_codes(OUT, 3, 4, &[30, 0, 50]);
    payload[1 + usize::from(request.hops[1].slot) * WIDTH + 217] ^= 1;
    let mut replies = Replies::default();
    assert!(
        request
            .finish_with_replies(&message(kind, &payload), NOW * 1000, &mut replies)
            .is_err()
    );
    assert_eq!(replies, Replies::default());
    // An accepted build reports none either.
    let (request, payload) = exchange_codes(OUT, 3, 4, &[]);
    let mut replies = Replies::default();
    assert!(
        request
            .finish_with_replies(&message(kind, &payload), NOW * 1000, &mut replies)
            .is_ok()
    );
    assert_eq!(replies, Replies::default());
}

#[test]
fn validates_all_replies_before_honoring_rejection() {
    let kind = MessageType::OutboundTunnelBuildReply;
    let (request, payload) = exchange(OUT, 3, 4, 20);
    assert_eq!(
        request.finish(&message(kind, &payload), NOW * 1000).err(),
        Some(Error::Rejected {
            hop: 0,
            code: Code::Transient
        })
    );
    let (request, mut payload) = exchange(OUT, 3, 4, 20);
    payload[1 + usize::from(request.hops[2].slot) * WIDTH + 217] ^= 1;
    assert_eq!(
        request.finish(&message(kind, &payload), NOW * 1000).err(),
        Some(Error::Crypto)
    );
}

fn wrap(request: &Request, inner: &Message<'_>) -> Vec<u8> {
    let short = inner.encode(Header::Short, 4096).unwrap();
    let mut body = vec![11];
    body.extend_from_slice(&((short.len() + 1) as u16).to_be_bytes());
    body.push(0);
    body.extend_from_slice(&short);
    body.extend_from_slice(&[254, 0, 2, 0, 0]);
    let garlic = request.garlic.as_ref().unwrap();
    ChaChaPoly::new(&garlic.key)
        .unwrap()
        .seal([0; 12], &garlic.tag[..], &mut body)
        .unwrap();
    let mut wire = ((body.len() + 8) as u32).to_be_bytes().to_vec();
    wire.extend_from_slice(&request.garlic_tag().unwrap());
    wire.extend_from_slice(&body);
    wire
}

#[test]
fn authenticates_outer_garlic_and_checks_inner_id_kind_and_expiration() {
    for case in 0..9 {
        let (request, payload) = exchange(OUT, 2, 4, 0);
        let mut inner = message(MessageType::OutboundTunnelBuildReply, &payload);
        match case {
            1 => inner.id ^= 1,
            2 => inner.kind = MessageType::ShortTunnelBuild,
            3 => inner.expiration_ms = (NOW - 61) * 1000,
            8 => inner.expiration_ms = (NOW - 60) * 1000,
            _ => {}
        }
        let mut wire = wrap(&request, &inner);
        match case {
            4 => wire[4] ^= 1,
            5 => wire[12] ^= 1,
            6 => wire[3] ^= 1,
            _ => {}
        }
        let mut outer = message(MessageType::Garlic, &wire);
        outer.id = 1234;
        match case {
            7 => outer.expiration_ms = NOW * 1000 - 60_001,
            8 => outer.expiration_ms = NOW * 1000 - 60_000,
            _ => {}
        }
        let result = request.finish(&outer, NOW * 1000);
        assert_eq!(result.is_ok(), matches!(case, 0 | 8));
    }
}

#[test]
fn a_build_refuses_a_hop_or_gateway_key_with_its_top_bit_set() {
    let mut path = path(3);
    let (_, payload) = Request::create(&path, IN, NOW, REPLY, 4, &entropy()).unwrap();
    path[1].public_key[31] |= 0x80;
    assert!(matches!(
        Request::create(&path, IN, NOW, REPLY, 4, &entropy()),
        Err(Error::InvalidPath)
    ));
    let inner = message(MessageType::ShortTunnelBuild, &payload);
    assert!(matches!(
        wrap_inbound(&inner, &path[1].public_key, &[98; 32], NOW),
        Err(Error::InvalidPath)
    ));
}

#[test]
fn wraps_an_inbound_build_with_date_and_local_delivery() {
    let path = path(3);
    let (_, payload) = Request::create(&path, IN, NOW, REPLY, 4, &entropy()).unwrap();
    let inner = message(MessageType::ShortTunnelBuild, &payload);
    let wire = wrap_inbound(&inner, &path[0].public_key, &[98; 32], NOW).unwrap();
    assert_eq!(wire[..4], ((wire.len() - 4) as u32).to_be_bytes());
    let (_, mut body) = decrypt(peer(0), &wire[4..]);
    assert_eq!(body[..3], [0, 0, 4]);
    assert_eq!(body[3..7], (NOW as u32).to_be_bytes());
    assert!(garlic::clove(&body).unwrap() == inner);
    let mut extended = vec![99, 0, 1, 23];
    extended.extend_from_slice(&body);
    extended.extend_from_slice(&[100, 0, 0]);
    assert!(garlic::clove(&extended).unwrap() == inner);
    extended.push(100);
    assert!(garlic::clove(&extended).is_err());
    let mut duplicate = body.clone();
    duplicate.extend_from_slice(&body[7..]);
    assert!(garlic::clove(&duplicate).is_err());
    for end in 0..body.len() {
        assert!(garlic::clove(&body[..end]).is_err());
    }
    body[10] = 0x40;
    assert!(garlic::clove(&body).is_err());
}

#[test]
fn invalid_path_and_malformed_reply_fail_closed() {
    for (n, count) in [(0, 4), (1, 0), (1, 9), (9, 8), (4, 3)] {
        assert!(Request::create(&path(n), OUT, NOW, REPLY, count, &entropy()).is_err());
    }
    let mut path = path(2);
    path[1].hash = path[0].hash;
    assert!(Request::create(&path, OUT, NOW, REPLY, 4, &entropy()).is_err());
    path[0].receive_id = 0;
    assert!(Request::create(&path[..1], OUT, NOW, REPLY, 4, &entropy()).is_err());
    path[1].public_key = [0; 32];
    assert!(Request::create(&path[1..], OUT, NOW, REPLY, 4, &entropy()).is_err());
    let (request, mut payload) = exchange(IN, 1, 4, 0);
    payload[0] = 1;
    assert_eq!(
        request
            .finish(
                &message(MessageType::ShortTunnelBuild, &payload),
                NOW * 1000
            )
            .err(),
        Some(Error::InvalidReply)
    );
}
