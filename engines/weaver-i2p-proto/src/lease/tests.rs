// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::i2np::{Header, Message, MessageType};
use crate::noise::{ChaChaPoly, SymmetricState, X25519};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

const NOW: u32 = 1_800_000_000;
const EXP: u64 = (NOW as u64 + 30) * 1000;
const MASTER: [u8; 32] = [9; 32];
const GATEWAY: RouterHash = RouterHash::new([7; 32]);
const INBOUND: Lease = Lease {
    gateway: GATEWAY,
    tunnel: 1024,
    expires: NOW + 550,
};

fn record(unpublished: bool) -> Vec<u8> {
    let address = destination(&MASTER, &[17; 352]).unwrap();
    Local {
        destination: &address,
        published: NOW,
        unpublished,
        classic: [1; 32],
        hybrid: Key {
            kem: Some(MlKem::MlKem768),
            public: [2; 32],
        },
        leases: &[
            Lease {
                tunnel: 512,
                expires: NOW + 5,
                ..INBOUND
            },
            INBOUND,
        ],
    }
    .sign(&MASTER)
    .unwrap()
}

fn resign(wire: &mut Vec<u8>, signer: &Ed25519KeyPair) {
    wire.truncate(wire.len() - 64);
    let bytes = [&[3][..], wire].concat();
    wire.extend_from_slice(signer.try_sign(&bytes).unwrap().as_ref());
}

#[test]
fn clear_record_advertises_two_keys_and_filters_expired_tunnels() {
    let wire = record(true);
    let verified = LeaseSet::parse(&wire).unwrap().verify(NOW + 5).unwrap();
    assert!(verified.unpublished());
    assert_eq!(verified.wire(), wire);
    assert_eq!(verified.published(), NOW);
    assert_eq!(verified.expires(), INBOUND.expires);
    assert_eq!(verified.leases().collect::<Vec<_>>(), [INBOUND]);
    assert_eq!(verified.preferred().kem, Some(MlKem::MlKem768));
    assert_eq!(
        verified.keys().map(|k| k.kem).collect::<Vec<_>>(),
        [Some(MlKem::MlKem768), None]
    );
    assert_eq!(
        verified.destination(),
        destination(&MASTER, &[17; 352]).unwrap()
    );
    assert_eq!(
        verified.hash(),
        Destination::parse(&wire[..391], 391).unwrap().hash()
    );
    assert_eq!(
        LeaseSet::parse(&wire)
            .unwrap()
            .verify(INBOUND.expires)
            .err(),
        Some(Error::Expired)
    );
    assert_eq!(
        LeaseSet::parse(&wire).unwrap().verify(NOW - 61).err(),
        Some(Error::Time)
    );
}

#[test]
fn prefer_any_supported_hybrid_even_when_listed_last() {
    let signer = Ed25519KeyPair::from_seed_unchecked(&MASTER).unwrap();
    for (code, kem) in [
        (5, MlKem::MlKem512),
        (6, MlKem::MlKem768),
        (7, MlKem::MlKem1024),
    ] {
        let mut wire = record(false);
        wire[403] = 4;
        wire[439] = code;
        resign(&mut wire, &signer);
        let parsed = LeaseSet::parse(&wire).unwrap().verify(NOW).unwrap();
        assert_eq!(parsed.preferred().kem, Some(kem));
        assert_eq!(parsed.keys().next().unwrap().kem, None);
    }
    let mut classic = record(false);
    classic[401] = 1;
    classic.drain(402..438);
    resign(&mut classic, &signer);
    assert_eq!(
        LeaseSet::parse(&classic)
            .unwrap()
            .verify(NOW)
            .unwrap()
            .preferred()
            .kem,
        None
    );
}

#[test]
fn an_elgamal_key_beside_x25519_is_skipped_and_alone_is_refused() {
    let signer = Ed25519KeyPair::from_seed_unchecked(&MASTER).unwrap();
    // The first key, the hybrid one, becomes a 256 byte ElGamal key.
    let elgamal = [&[0, 0, 1, 0][..], &[5; 256]].concat();
    let mut both = record(false);
    both.splice(402..438, elgamal.iter().copied());
    resign(&mut both, &signer);
    let parsed = LeaseSet::parse(&both).unwrap().verify(NOW).unwrap();
    assert_eq!(parsed.preferred().kem, None);
    assert_eq!(parsed.preferred().public, [1; 32]);
    assert_eq!(parsed.keys().count(), 1);
    let mut alone = record(false);
    alone[401] = 1;
    alone.splice(402..474, elgamal.iter().copied());
    resign(&mut alone, &signer);
    assert_eq!(
        LeaseSet::parse(&alone).and_then(|r| r.verify(NOW)).err(),
        Some(Error::Keys)
    );
}

#[test]
fn checks_both_signatures_and_expiration_of_offline_key() {
    let master = Ed25519KeyPair::from_seed_unchecked(&MASTER).unwrap();
    let temporary = Ed25519KeyPair::from_seed_unchecked(&[34; 32]).unwrap();
    let mut delegation = (NOW + 95).to_be_bytes().to_vec();
    delegation.extend_from_slice(&[0, 7]);
    delegation.extend_from_slice(temporary.public_key().as_ref());
    delegation.extend_from_slice(master.try_sign(&delegation).unwrap().as_ref());
    let mut wire = record(false);
    wire[398] = 1;
    wire.splice(399..399, delegation);
    resign(&mut wire, &temporary);
    assert_eq!(
        LeaseSet::parse(&wire)
            .unwrap()
            .verify(NOW)
            .unwrap()
            .expires(),
        NOW + 95
    );
    assert_eq!(
        LeaseSet::parse(&wire).unwrap().verify(NOW + 95).err(),
        Some(Error::Expired)
    );
    resign(&mut wire, &master);
    assert_eq!(
        LeaseSet::parse(&wire).unwrap().verify(NOW).err(),
        Some(Error::Signature)
    );
    wire[437] ^= 1;
    resign(&mut wire, &temporary);
    assert_eq!(
        LeaseSet::parse(&wire).unwrap().verify(NOW).err(),
        Some(Error::Signature)
    );
}

#[test]
fn rejects_malformed_counts_wrong_signature_and_noncanonical_mapping() {
    let wire = record(false);
    for end in 0..wire.len() {
        assert!(LeaseSet::parse(&wire[..end]).is_err());
    }
    assert_eq!(
        LeaseSet::parse(&[0; MAX_BYTES + 1]).err(),
        Some(Error::Size)
    );
    for (offset, value, error) in [
        (397, 1, Error::Flags),
        (401, 9, Error::Keys),
        (403, 4, Error::Keys),
        (405, 33, Error::Keys),
        (474, 17, Error::Leases),
        (474, 0, Error::Leases),
    ] {
        let mut bad = wire.clone();
        bad[offset] = value;
        assert_eq!(LeaseSet::parse(&bad).err(), Some(error));
    }
    let mut bad = wire.clone();
    bad.splice(399..401, *b"\0\x0a\x01z=\0;\x01a=\0;");
    assert_eq!(LeaseSet::parse(&bad).err(), Some(Error::Options));
    let mut bad = wire;
    bad[411] ^= 1;
    assert_eq!(
        LeaseSet::parse(&bad).unwrap().verify(NOW).err(),
        Some(Error::Signature)
    );
    bad.push(0);
    assert_eq!(LeaseSet::parse(&bad).err(), Some(Error::TrailingData));
}

fn standard(wire: &[u8]) -> Message<'_> {
    Message::parse(Header::Standard, wire, wire.len()).unwrap()
}

#[test]
fn stores_bind_the_clear_record_and_preserve_publication_policy() {
    let reply = Reply {
        token: 15,
        gateway: GATEWAY,
        tunnel: 8,
    };
    let public = record(false);
    let wire = store(&public, Some(reply), 1, EXP).unwrap();
    let msg = standard(&wire);
    assert_eq!(&msg.payload[32..41], &[3, 0, 0, 0, 15, 0, 0, 0, 8]);
    assert_eq!(&msg.payload[41..73], GATEWAY.as_bytes());
    assert_eq!(
        decode_store(&msg).unwrap().verify(NOW).unwrap().wire(),
        public
    );
    let mut bad = msg.payload.to_vec();
    bad[0] ^= 1;
    assert_eq!(
        decode_store(&Message {
            payload: &bad,
            ..msg
        })
        .err(),
        Some(Error::WrongHash)
    );
    bad[32] = 5;
    assert_eq!(
        decode_store(&Message {
            payload: &bad,
            ..msg
        })
        .err(),
        Some(Error::Message)
    );
    let hidden = record(true);
    assert_eq!(
        store(&hidden, Some(reply), 1, EXP).err(),
        Some(Error::Unpublished)
    );
    let direct = store(&hidden, None, 1, EXP).unwrap();
    assert!(
        decode_store(&standard(&direct))
            .unwrap()
            .verify(NOW)
            .unwrap()
            .unpublished()
    );
    assert_eq!(
        wrap(&direct, &[3; 32], &[1; 32], NOW, 5, EXP, &[]).err(),
        Some(Error::Unpublished)
    );
}

#[test]
fn lookup_uses_one_time_tag_and_local_noise_n_clove() {
    let reply = LookupReply {
        gateway: GATEWAY,
        tunnel: 1,
        key: [3; 32],
        tag: [5; 8],
    };
    let wire = lookup(
        DestHash::new([1; 32]),
        reply,
        &[RouterHash::new([2; 32])],
        10,
        EXP,
    )
    .unwrap();
    let msg = standard(&wire);
    assert_eq!(&msg.payload[..32], &[1; 32]);
    assert_eq!(&msg.payload[32..64], GATEWAY.as_bytes());
    assert_eq!(&msg.payload[64..71], &[0x15, 0, 0, 0, 1, 0, 1]);
    assert_eq!(&msg.payload[71..103], &[2; 32]);
    assert_eq!(&msg.payload[103..135], &[3; 32]);
    assert_eq!(msg.payload[135], 1);
    assert_eq!(&msg.payload[136..], &[5; 8]);
    let recipient = X25519::new(&[6; 32]).unwrap();
    let public = recipient.public_key().unwrap();
    let sealed = wrap(&wire, &public, &[7; 32], NOW, 55, EXP, &[84; 7]).unwrap();
    let outer = standard(&sealed);
    assert_eq!(outer.kind, MessageType::Garlic);
    let ephemeral: &[u8; 32] = outer.payload[4..36].try_into().unwrap();
    let mut state = SymmetricState::new(b"Noise_N_25519_ChaChaPoly_SHA256");
    state.mix_hash(&public);
    state.mix_hash(ephemeral);
    state
        .mix_key(&recipient.agree(ephemeral).unwrap()[..])
        .unwrap();
    let mut blocks = outer.payload[36..].to_vec();
    state.decrypt_and_hash(&mut blocks).unwrap();
    assert_eq!(&blocks[..3], &[0, 0, 4]);
    assert_eq!(&blocks[3..7], &NOW.to_be_bytes());
    assert_eq!(&blocks[7..11], &[11, 0, 154, 0]);
    assert_eq!(&blocks[11..164], msg.encode(Header::Short, 256).unwrap());
    assert_eq!(&blocks[164..167], &[254, 0, 7]);
    assert_eq!(&blocks[167..], &[84; 7]);
}

#[test]
fn lookups_and_stores_are_sealed_to_a_router_key_with_its_top_bit_set() {
    let recipient = X25519::new(&[6; 32]).unwrap();
    let mut key = recipient.public_key().unwrap();
    key[31] |= 0x80;
    let reply = LookupReply {
        gateway: GATEWAY,
        tunnel: 1,
        key: [3; 32],
        tag: [5; 8],
    };
    for inner in [
        lookup(DestHash::new([1; 32]), reply, &[], 10, EXP).unwrap(),
        store(&record(false), None, 98, EXP).unwrap(),
    ] {
        let sealed = wrap(&inner, &key, &[7; 32], NOW, 55, EXP, &[]).unwrap();
        let outer = standard(&sealed);
        let ephemeral: &[u8; 32] = outer.payload[4..36].try_into().unwrap();
        // The recipient hashes its key as it published it.
        let mut state = SymmetricState::new(crate::noise::NOISE_N);
        state.mix_hash(&key);
        state.mix_hash(ephemeral);
        state
            .mix_key(&recipient.agree(ephemeral).unwrap()[..])
            .unwrap();
        state
            .decrypt_and_hash(&mut outer.payload[36..].to_vec())
            .unwrap();
    }
}

fn sealed_reply(blocks: &[u8]) -> Vec<u8> {
    let mut data = blocks.to_vec();
    ChaChaPoly::new(&[3; 32])
        .unwrap()
        .seal([0; 12], &[5; 8], &mut data)
        .unwrap();
    let mut payload = ((8 + data.len()) as u32).to_be_bytes().to_vec();
    payload.extend_from_slice(&[5; 8]);
    payload.extend_from_slice(&data);
    Message {
        kind: MessageType::Garlic,
        id: 5,
        expiration_ms: EXP,
        payload: &payload,
    }
    .encode(Header::Standard, 8192)
    .unwrap()
}

#[test]
fn authenticated_one_time_replies_reject_modified_or_forwarded_cloves() {
    let store = store(&record(false), None, 98, EXP).unwrap();
    let short = standard(&store).encode(Header::Short, 8192).unwrap();
    let mut blocks = vec![11];
    blocks.extend_from_slice(&((short.len() + 1) as u16).to_be_bytes());
    blocks.push(0);
    blocks.extend_from_slice(&short);
    blocks.extend_from_slice(&[254, 0, 0]);
    let wire = sealed_reply(&blocks);
    let outer = standard(&wire);
    assert_eq!(open_reply(&outer, &[3; 32], &[5; 8], NOW).unwrap(), store);
    assert_eq!(
        open_reply(&outer, &[3; 32], &[4; 8], NOW).err(),
        Some(Error::Reply)
    );
    assert_eq!(
        open_reply(&outer, &[4; 32], &[5; 8], NOW).err(),
        Some(Error::Crypto)
    );
    assert_eq!(
        open_reply(&outer, &[3; 32], &[5; 8], NOW + 91).err(),
        Some(Error::Expired)
    );
    let mut extended = vec![88, 0, 1, 22];
    extended.extend_from_slice(&blocks);
    let wrapped = sealed_reply(&extended);
    assert_eq!(
        open_reply(&standard(&wrapped), &[3; 32], &[5; 8], NOW + 90).unwrap(),
        store
    );
    let mut payload = outer.payload.to_vec();
    payload[15] ^= 1;
    assert_eq!(
        open_reply(
            &Message {
                payload: &payload,
                ..outer
            },
            &[3; 32],
            &[5; 8],
            NOW
        )
        .err(),
        Some(Error::Crypto)
    );
    blocks[3] = 0x40;
    let forwarded = sealed_reply(&blocks);
    assert_eq!(
        open_reply(&standard(&forwarded), &[3; 32], &[5; 8], NOW).err(),
        Some(Error::Reply)
    );
}

#[test]
fn only_tunnel_lookups_with_an_encrypted_reply_may_be_sealed() {
    let wire = lookup(
        DestHash::new([1; 32]),
        LookupReply {
            gateway: GATEWAY,
            tunnel: 1,
            key: [3; 32],
            tag: [5; 8],
        },
        &[],
        10,
        EXP,
    )
    .unwrap();
    let public = X25519::new(&[6; 32]).unwrap().public_key().unwrap();
    let with = |flag: u8, len: usize| {
        let msg = standard(&wire);
        let mut payload = msg.payload[..len].to_vec();
        payload[64] = flag;
        let inner = Message {
            payload: &payload,
            ..msg
        }
        .encode(Header::Standard, 512)
        .unwrap();
        wrap(&inner, &public, &[7; 32], NOW, 55, EXP, &[])
    };
    assert_eq!(Lookup::LeaseSet.flag(), 0x15);
    assert_eq!(Lookup::RouterInfo.flag(), 0x19);
    assert!(with(Lookup::LeaseSet.flag(), 112).is_ok());
    assert!(with(Lookup::RouterInfo.flag(), 112).is_ok());
    // Any other lookup, and one asking for a plaintext reply, is refused.
    for flag in [0x11, 0x1d] {
        assert_eq!(with(flag, 112).err(), Some(Error::Message), "{flag:#x}");
    }
    for flag in [0x05, 0x09] {
        assert_eq!(with(flag, 71).err(), Some(Error::Message), "{flag:#x}");
    }
}
