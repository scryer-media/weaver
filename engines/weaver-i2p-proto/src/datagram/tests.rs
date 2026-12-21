// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use flate2::{Compression, GzBuilder};
use std::io::Write;

const TARGET: DestHash = DestHash::new([9; 32]);

fn ed_destination(seed: u8) -> Vec<u8> {
    let key = Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let mut destination = vec![0; 391];
    destination[352..384].copy_from_slice(key.public_key().as_ref());
    destination[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    destination
}

fn local(seed: u8) -> Local {
    Local::new(ed_destination(seed).into(), &[seed; 32]).unwrap()
}

// One pair, "a=b;", in the Mapping wire form.
const PAIRS: [u8; 6] = [1, b'a', b'=', 1, b'b', b';'];

fn mapping() -> Mapping<'static> {
    Mapping::parse(&PAIRS).unwrap()
}

fn gzipped(protocol: u8, from: u16, to: u16, body: &[u8]) -> Vec<u8> {
    let mut encoder = GzBuilder::new()
        .operating_system(protocol)
        // Gzip's mtime is little endian; I2CP puts big-endian ports in it.
        .mtime(u32::from_le_bytes(
            [from.to_be_bytes(), to.to_be_bytes()]
                .concat()
                .try_into()
                .unwrap(),
        ))
        .write(Vec::new(), Compression::best());
    encoder.write_all(body).unwrap();
    let gzip = encoder.finish().unwrap();
    let mut data = (gzip.len() as u32).to_be_bytes().to_vec();
    data.extend(gzip);
    data
}

fn err3(body: &[u8]) -> Error {
    match Datagram3::decode(body) {
        Ok(_) => panic!("decoded"),
        Err(error) => error,
    }
}

fn reprefix(data: &mut [u8]) {
    let len = (data.len() - 4) as u32;
    data[..4].copy_from_slice(&len.to_be_bytes());
}

const KINDS: [Kind; 4] = [Kind::Datagram1, Kind::Raw, Kind::Datagram2, Kind::Datagram3];

#[test]
fn protocol_numbers_are_those_of_the_datagram_specification() {
    assert_eq!(Kind::Datagram1.protocol(), 17);
    assert_eq!(Kind::Raw.protocol(), 18);
    assert_eq!(Kind::Datagram2.protocol(), 19);
    assert_eq!(Kind::Datagram3.protocol(), 20);
    for kind in KINDS {
        assert_eq!(Kind::from_protocol(kind.protocol()), Some(kind));
    }
    // Streaming is not a datagram read here.
    for other in [0, 6, 16, 21, 255] {
        assert_eq!(Kind::from_protocol(other), None);
    }
}

#[test]
fn wrap_writes_the_i2cp_gzip_header_and_one_stored_block() {
    let data = wrap(Kind::Datagram3, 6880, 6969, b"abc").unwrap();
    let gzip_len = 10 + 5 + 3 + 8;
    assert_eq!(&data[..4], &(gzip_len as u32).to_be_bytes());
    // Magic, flags, source port and destination port in the mtime field,
    // extra flags 2 as Java and i2pd write them, protocol in the OS byte.
    assert_eq!(
        &data[4..14],
        &[31, 139, 8, 0, 0x1a, 0xe0, 0x1b, 0x39, 2, 20]
    );
    assert_eq!(&data[14..19], &[1, 3, 0, 0xfc, 0xff]);
    assert_eq!(&data[19..22], b"abc");
    assert_eq!(&data[26..], &3u32.to_le_bytes());
    assert_eq!(Kind::of(&data), Some(Kind::Datagram3));
}

// Java's readers accept extra flags 0, 2 and 4, i2pd's do not read them,
// and neither does this one.
#[test]
fn any_extra_flags_byte_is_read() {
    let mut data = wrap(Kind::Raw, 1, 2, b"payload").unwrap().to_vec();
    for xfl in [0, 2, 4] {
        data[12] = xfl;
        assert_eq!(unwrap(&data).unwrap().body, b"payload");
    }
}

#[test]
fn every_kind_round_trips_through_its_envelope() {
    for kind in KINDS {
        for body in [&b""[..], b"x", &[7; MAX_BODY]] {
            let envelope = unwrap(&wrap(kind, 1, 65535, body).unwrap()).unwrap();
            assert_eq!(envelope.kind, kind);
            assert_eq!((envelope.from_port, envelope.to_port), (1, 65535));
            assert_eq!(envelope.body, body);
        }
    }
    assert_eq!(wrap(Kind::Raw, 0, 0, &[0; MAX_BODY + 1]), Err(Error::Size));
}

// Java gzips a Datagram2 (UDPTrackerClient.sendMessage sets gzip), so a
// real DEFLATE stream must be read, not only the stored blocks sent here.
#[test]
fn a_compressed_payload_is_read() {
    let body = [0x55; 4000];
    let data = gzipped(19, 6880, 6969, &body);
    assert!(data.len() < 200);
    let envelope = unwrap(&data).unwrap();
    assert_eq!(envelope.kind, Kind::Datagram2);
    assert_eq!((envelope.from_port, envelope.to_port), (6880, 6969));
    assert_eq!(envelope.body, body);
}

#[test]
fn an_envelope_is_bounded_before_it_is_decompressed() {
    // A small stream that would inflate past the bound is refused by the
    // size its trailer declares, before any allocation.
    let bomb = gzipped(18, 0, 0, &[0; MAX_BODY + 1]);
    assert!(bomb.len() < 100);
    assert_eq!(unwrap(&bomb).unwrap_err(), Error::Size);

    // A trailer that understates the output is caught at that many bytes.
    let mut lying = gzipped(18, 0, 0, &[1; 64]);
    let end = lying.len();
    lying[end - 4..].copy_from_slice(&32u32.to_le_bytes());
    assert_eq!(unwrap(&lying).unwrap_err(), Error::Gzip);

    // A trailer that overstates it, up to the bound, is refused once the
    // member ends short; the body only grew to what arrived.
    let mut overstated = gzipped(18, 0, 0, &[1; 64]);
    let end = overstated.len();
    overstated[end - 4..].copy_from_slice(&(MAX_BODY as u32).to_le_bytes());
    assert_eq!(unwrap(&overstated).unwrap_err(), Error::Gzip);

    let mut long = vec![0; MAX_DATA + 1];
    reprefix(&mut long);
    assert_eq!(unwrap(&long).unwrap_err(), Error::Size);
    assert_eq!(unwrap(&[0; 21]).unwrap_err(), Error::Size);
}

#[test]
fn a_malformed_envelope_is_refused() {
    let good = wrap(Kind::Raw, 1, 2, b"payload").unwrap().to_vec();
    assert!(unwrap(&good).is_ok());

    let mut prefix = good.clone();
    prefix[3] ^= 1;
    assert_eq!(unwrap(&prefix).unwrap_err(), Error::Size);

    let mut magic = good.clone();
    magic[5] = 0;
    assert_eq!(unwrap(&magic).unwrap_err(), Error::Gzip);

    // A header with optional fields would move the port bytes.
    let mut header = good.clone();
    header[7] = 4;
    assert_eq!(unwrap(&header).unwrap_err(), Error::Gzip);

    for protocol in [6, 16, 21] {
        let mut other = good.clone();
        other[13] = protocol;
        assert_eq!(unwrap(&other).unwrap_err(), Error::Protocol);
    }

    let mut crc = good.clone();
    let at = crc.len() - 8;
    crc[at] ^= 1;
    assert_eq!(unwrap(&crc).unwrap_err(), Error::Gzip);

    let mut payload = good.clone();
    payload[19] ^= 1;
    assert_eq!(unwrap(&payload).unwrap_err(), Error::Gzip);

    // A second member after the first is not read.
    let mut twice = good.clone();
    twice.extend_from_slice(&good[4..]);
    reprefix(&mut twice);
    assert_eq!(unwrap(&twice).unwrap_err(), Error::Gzip);

    let mut short = good.clone();
    short.truncate(good.len() - 1);
    reprefix(&mut short);
    assert!(unwrap(&short).is_err());
}

#[test]
fn datagram3_is_the_sender_hash_flags_options_and_payload() {
    let from = DestHash::new([3; 32]);
    let plain = Datagram3::encode(from, None, b"announce").unwrap();
    let mut expected = vec![3; 32];
    expected.extend([0, 3]);
    expected.extend(b"announce");
    assert_eq!(plain, expected);

    let with = Datagram3::encode(from, Some(mapping()), b"announce").unwrap();
    let mut expected = vec![3; 32];
    expected.extend([0, 0x13, 0, 6]);
    expected.extend(PAIRS);
    expected.extend(b"announce");
    assert_eq!(with, expected);

    // An empty mapping is not written, as Java does not write one.
    let empty = Mapping::parse(&[]).unwrap();
    assert_eq!(
        Datagram3::encode(from, Some(empty), b"announce").unwrap(),
        plain
    );

    let read = Datagram3::decode(&with).unwrap();
    assert_eq!(read.from, from);
    assert_eq!(
        read.flags,
        Flags {
            options: true,
            offline: false
        }
    );
    assert_eq!(read.options.unwrap().get(b"a"), Some(&b"b"[..]));
    assert_eq!(read.payload, b"announce");

    let read = Datagram3::decode(&plain).unwrap();
    assert!(read.options.is_none());
    assert_eq!(read.payload, b"announce");
}

#[test]
fn datagram3_reads_are_bounded_and_typed() {
    let from = DestHash::new([3; 32]);
    let good = Datagram3::encode(from, Some(mapping()), b"x").unwrap();

    assert_eq!(err3(&good[..33]), Error::Size);
    assert!(Datagram3::decode(&good[..34]).is_err());
    assert_eq!(err3(&[0; MAX_BODY + 1]), Error::Size);

    for version in [0, 1, 2, 4, 15] {
        let mut other = good.clone();
        other[33] = 0x10 | version;
        assert_eq!(err3(&other), Error::Version);
    }

    // The options length runs past the datagram.
    let mut long = good.clone();
    long[35] = 200;
    assert_eq!(err3(&long), Error::Options);

    // Keys out of order are not a mapping.
    let mut unsorted = vec![3; 32];
    unsorted.extend([0, 0x13, 0, 12]);
    unsorted.extend([1, b'b', b'=', 1, b'1', b';', 1, b'a', b'=', 1, b'2', b';']);
    assert_eq!(err3(&unsorted), Error::Options);

    // Reserved bits are ignored, as Java and i2pd ignore them.
    let mut reserved = good.clone();
    reserved[32] = 0xff;
    reserved[33] |= 0xe0;
    assert_eq!(Datagram3::decode(&reserved).unwrap().payload, b"x");

    let max = Datagram3::encode(from, None, &[0; MAX_BODY - 34]).unwrap();
    assert_eq!(max.len(), MAX_BODY);
    assert!(Datagram3::decode(&max).is_ok());
    assert_eq!(
        Datagram3::encode(from, None, &[0; MAX_BODY - 33]).unwrap_err(),
        Error::Size
    );
}

#[test]
fn datagram2_layout_and_signature_follow_the_specification() {
    let local = local(5);
    let payload = b"connect";
    let wire = Datagram2::encode(&local, TARGET, None, payload).unwrap();
    let destination = ed_destination(5);
    assert_eq!(&wire[..391], destination);
    assert_eq!(&wire[391..393], &[0, 2]);
    assert_eq!(&wire[393..400], payload);
    assert_eq!(wire.len(), 391 + 2 + 7 + 64);

    // The signature covers the recipient's hash, not sent, then the
    // datagram from its flags on.
    let mut signed = TARGET.as_bytes().to_vec();
    signed.extend(&wire[391..400]);
    let key = ed25519_dalek::VerifyingKey::from_bytes(&destination[352..384].try_into().unwrap())
        .unwrap();
    let signature = ed25519_dalek::Signature::from_bytes(&wire[400..].try_into().unwrap());
    key.verify_strict(&signed, &signature).unwrap();

    let with = Datagram2::encode(&local, TARGET, Some(mapping()), payload).unwrap();
    assert_eq!(&with[391..397], &[0, 0x12, 0, 6, 1, b'a']);
    assert_eq!(&with[397..401], &PAIRS[2..]);
    assert_eq!(&with[401..408], payload);
}

#[test]
fn datagram2_round_trips_for_its_recipient() {
    let local = local(5);
    for options in [None, Some(mapping())] {
        let mut wire = Datagram2::encode(&local, TARGET, options, b"connect").unwrap();
        let copy = wire.clone();
        let read = Datagram2::verify(&mut wire, TARGET).unwrap();
        assert_eq!(read.from, ed_destination(5));
        assert_eq!(read.from_hash, local.hash());
        assert_eq!(read.flags.options, options.is_some());
        assert_eq!(
            read.options.map(|m| m.get(b"a")),
            options.map(|_| Some(&b"b"[..]))
        );
        assert_eq!(read.payload, b"connect");
        assert_eq!(wire, copy);
    }
    let mut empty = Datagram2::encode(&local, TARGET, None, b"").unwrap();
    assert_eq!(Datagram2::verify(&mut empty, TARGET).unwrap().payload, b"");
}

#[test]
fn a_tampered_datagram2_is_refused_and_left_as_it_came() {
    let local = local(5);
    let good = Datagram2::encode(&local, TARGET, Some(mapping()), b"connect").unwrap();
    let check = |mut wire: Vec<u8>, target: DestHash| {
        let copy = wire.clone();
        let result = Datagram2::verify(&mut wire, target).map(|_| ());
        assert_eq!(wire, copy);
        result
    };
    assert_eq!(check(good.clone(), TARGET), Ok(()));

    // Sent to another destination: a copy is not accepted here.
    assert_eq!(
        check(good.clone(), DestHash::new([8; 32])),
        Err(Error::Signature)
    );
    // A reserved flag bit is covered by the signature.
    let mut reserved = good.clone();
    reserved[391] = 0x80;
    assert_eq!(check(reserved, TARGET), Err(Error::Signature));
    for at in [399, 401, good.len() - 1] {
        let mut flipped = good.clone();
        flipped[at] ^= 1;
        assert_eq!(check(flipped, TARGET), Err(Error::Signature), "byte {at}");
    }
    // Another sender's key under the same contents.
    let mut sender = good.clone();
    sender[352..384].copy_from_slice(&ed_destination(6)[352..384]);
    assert_eq!(check(sender, TARGET), Err(Error::Signature));

    let mut version = good.clone();
    version[392] = 0x13;
    assert_eq!(check(version, TARGET), Err(Error::Version));
    let mut offline = good.clone();
    offline[392] |= 0x20;
    assert_eq!(check(offline, TARGET), Err(Error::Offline));
    let mut options = good.clone();
    options[394] = 0xff;
    assert_eq!(check(options, TARGET), Err(Error::Options));

    let mut cut = good.clone();
    cut.truncate(391 + 2 + 2 + 6 + 63);
    assert_eq!(check(cut, TARGET), Err(Error::Size));
    let mut short = good.clone();
    short.truncate(DATAGRAM2_MIN - 1);
    assert_eq!(check(short, TARGET), Err(Error::Size));
    assert_eq!(check(vec![0; MAX_BODY + 1], TARGET), Err(Error::Size));
    let mut certificate = good.clone();
    certificate[386] = 5;
    assert_eq!(check(certificate, TARGET), Err(Error::Destination));
    let mut certificate = good.clone();
    certificate[384] = 3;
    assert_eq!(check(certificate, TARGET), Err(Error::Destination));
}

#[test]
fn datagram2_from_any_signature_type_but_ed25519_or_dsa_is_refused() {
    let local = local(5);
    let good = Datagram2::encode(&local, TARGET, None, b"connect").unwrap();
    // ECDSA P-256, P-384, P-521, RSA, Ed25519ph and RedDSA.
    for kind in [1u16, 2, 3, 4, 5, 6, 8, 11] {
        let mut other = good.clone();
        other[387..389].copy_from_slice(&kind.to_be_bytes());
        assert_eq!(
            check_type(other),
            Err(Error::SignatureType),
            "signature type {kind}"
        );
    }

    fn check_type(mut wire: Vec<u8>) -> Result<()> {
        Datagram2::verify(&mut wire, TARGET).map(|_| ())
    }
}

#[test]
fn datagram2_size_is_bounded_on_send() {
    let local = local(5);
    let room = MAX_BODY - 391 - 2 - 64;
    let max = Datagram2::encode(&local, TARGET, None, &vec![0; room]).unwrap();
    assert_eq!(max.len(), MAX_BODY);
    let mut max = max;
    assert!(Datagram2::verify(&mut max, TARGET).is_ok());
    assert_eq!(
        Datagram2::encode(&local, TARGET, None, &vec![0; room + 1]).unwrap_err(),
        Error::Size
    );
}

// A DSA-SHA1 sender, signed outside this crate with I2P's DSA group over
// the recipient hash [9; 32], flags 0x0002 and the payload below.
const DSA_KEY: &str = "7120ee5552112fd1ddd34d1648382c405fdb56a23f97477a82d31d25fcdf10b4\
5c796ea5a688e8d889c973867be3dbf57c3aace8d09e3120302d0df516997046\
044ed8271b151d8aca41559e5d74c0a2b99ffb05cb7fb5a9b53b5a2a11a32aa9\
564650c1020b659dc3f1aed91ad542a50b2399c38fa711f5438490fc08bca350";
const DSA_SIGNATURE: &str = "2c6b42d79242acf0808ff0c73b5d50d8447b3298\
7790a643969dadaf3ad97f26f41aea0159c3a43a";
const DSA_PAYLOAD: &[u8] = b"weaver dsa datagram2";

fn dsa_datagram() -> Vec<u8> {
    let mut wire = vec![0; 256];
    wire.extend(hex::decode(DSA_KEY).unwrap());
    wire.extend([0, 0, 0]);
    wire.extend([0, 2]);
    wire.extend(DSA_PAYLOAD);
    wire.extend(hex::decode(DSA_SIGNATURE).unwrap());
    wire
}

#[test]
fn a_dsa_datagram2_is_verified() {
    let mut wire = dsa_datagram();
    let read = Datagram2::verify(&mut wire, TARGET).unwrap();
    assert_eq!(read.from.len(), 387);
    assert_eq!(read.payload, DSA_PAYLOAD);

    let mut other = dsa_datagram();
    assert_eq!(
        Datagram2::verify(&mut other, DestHash::new([8; 32])).map(|_| ()),
        Err(Error::Signature)
    );
    let mut flipped = dsa_datagram();
    flipped[390] ^= 1;
    assert_eq!(
        Datagram2::verify(&mut flipped, TARGET).map(|_| ()),
        Err(Error::Signature)
    );
}

// Java's dissector, rule for rule: at least 427 bytes
// (I2PDatagramDissector.java:34,74); a destination, 387 bytes and its
// certificate (:81); a signature as long as its type (:82-87); the rest is
// the payload (:90); a DSA-SHA1 signature is checked over the payload's
// SHA-256, any other over the payload (:95-103, :237-243). Returns the
// destination's length and the payload.
fn java_dissect(dgram: &[u8]) -> Option<(usize, &[u8])> {
    if dgram.len() < 387 + 40 {
        return None;
    }
    let dest = 387 + usize::from(u16::from_be_bytes([dgram[385], dgram[386]]));
    let kind = match dgram[384] {
        0 => 0,
        5 => u16::from_be_bytes([dgram[387], dgram[388]]),
        _ => return None,
    };
    let sig_len = match kind {
        0 => 40,
        7 => 64,
        _ => return None,
    };
    let signature = dgram.get(dest..dest + sig_len)?;
    let payload = &dgram[dest + sig_len..];
    let verified = match kind {
        0 => {
            let hash = digest(&SHA256, payload);
            crate::signature::dsa_sha1(
                dgram[256..384].try_into().unwrap(),
                hash.as_ref(),
                signature.try_into().unwrap(),
            )
            .is_ok()
        }
        _ => ed25519_dalek::VerifyingKey::from_bytes(&dgram[352..384].try_into().unwrap())
            .unwrap()
            .verify_strict(
                payload,
                &ed25519_dalek::Signature::from_bytes(signature.try_into().unwrap()),
            )
            .is_ok(),
    };
    verified.then_some((dest, payload))
}

// Java's maker, rule for rule: the destination, then the signature, then
// the payload; an Ed25519 key signs the payload itself
// (I2PDatagramMaker.java:106-124).
fn java_make(seed: u8, payload: &[u8]) -> Vec<u8> {
    let key = Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let mut dgram = ed_destination(seed);
    dgram.extend(key.sign(payload).as_ref());
    dgram.extend(payload);
    dgram
}

#[test]
fn a_datagram1_built_here_is_what_java_makes_and_reads() {
    let local = local(5);
    for payload in [&b""[..], b"d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:pinge"] {
        let wire = Datagram1::encode(&local, payload).unwrap();
        assert_eq!(&wire[..391], ed_destination(5));
        assert_eq!(wire.len(), 391 + 64 + payload.len());
        assert_eq!(wire, java_make(5, payload));
        assert_eq!(java_dissect(&wire), Some((391, payload)));
    }
}

#[test]
fn a_datagram1_java_makes_is_verified_here() {
    let wire = java_make(6, b"d1:rd2:id20:bbbbbbbbbbbbbbbbbbbbee");
    let read = Datagram1::verify(&wire).unwrap();
    assert_eq!(read.from, ed_destination(6));
    assert_eq!(read.from_hash, local(6).hash());
    assert_eq!(read.payload, b"d1:rd2:id20:bbbbbbbbbbbbbbbbbbbbee");
    let carried = Datagram1::verify_from(&wire, local(6).hash()).unwrap();
    assert_eq!(carried.payload, read.payload);
}

// A DSA-SHA1 sender, signed outside this crate as Java's maker signs it
// (I2PDatagramMaker.java:112-117): DSA, with I2P's group, over the SHA-256
// of the payload below.
const DSA1_KEY: &str = "23dbc47f15aad21889bed38f04117bae5670b24cc099d7f9a5f8fbb5ab1beed6\
6f869e544a97b866ffb2a3d7570059e021aabc57a27c1a438110b1bc783477fd\
ff0c647b2643d3ab412862a18c822db23498634eaa9710031261f144a7527e28\
ed581dd2c89c0ab50192dbfb6ccfb0fd22d47cd84e3ff0672485080208e00e3f";
const DSA1_SIGNATURE: &str = "64b8d6fd807c0f6f6347ef948632ed22fa6075d0\
8ca8b9b07d7332e1a81a434507e04da59e83ed59";
const DSA1_PAYLOAD: &[u8] = b"weaver dsa datagram1";

fn dsa_datagram1() -> Vec<u8> {
    let mut wire = vec![0; 256];
    wire.extend(hex::decode(DSA1_KEY).unwrap());
    wire.extend([0, 0, 0]);
    wire.extend(hex::decode(DSA1_SIGNATURE).unwrap());
    wire.extend(DSA1_PAYLOAD);
    wire
}

#[test]
fn a_dsa_datagram1_is_verified() {
    let wire = dsa_datagram1();
    assert_eq!(java_dissect(&wire), Some((387, DSA1_PAYLOAD)));
    let read = Datagram1::verify(&wire).unwrap();
    assert_eq!(read.from.len(), 387);
    assert_eq!(read.payload, DSA1_PAYLOAD);
    // The signature is of the payload's SHA-256, not the payload.
    let mut flipped = dsa_datagram1();
    *flipped.last_mut().unwrap() ^= 1;
    assert_eq!(java_dissect(&flipped), None);
    assert_eq!(
        Datagram1::verify(&flipped).map(|_| ()),
        Err(Error::Signature)
    );
    // The shortest datagram: a DSA sender and an empty payload.
    let mut short = dsa_datagram1();
    short.truncate(427);
    assert_eq!(Datagram1::verify(&short).map(|_| ()), Err(Error::Signature));
}

#[test]
fn a_tampered_or_misshapen_datagram1_is_refused_with_its_cause() {
    let good = java_make(5, b"find_node");
    let check = |wire: &[u8]| Datagram1::verify(wire).map(|_| ());
    assert_eq!(check(&good), Ok(()));
    for at in [391, 391 + 63, good.len() - 1] {
        let mut flipped = good.clone();
        flipped[at] ^= 1;
        assert_eq!(check(&flipped), Err(Error::Signature), "byte {at}");
    }
    // Signed by another key: seed 6 signs, seed 5's destination is sent.
    let mut other = java_make(6, b"find_node");
    other[..391].copy_from_slice(&ed_destination(5));
    assert_eq!(check(&other), Err(Error::Signature));
    // Truncated: below the shortest datagram, and inside the signature.
    assert_eq!(check(&good[..426]), Err(Error::Size));
    assert_eq!(check(&good[..391 + 63]), Err(Error::Size));
    // A certificate that runs past the end.
    let mut long = good.clone();
    long[385..387].copy_from_slice(&200u16.to_be_bytes());
    assert_eq!(check(&long), Err(Error::Size));
    // Oversized: refused before anything is read.
    assert_eq!(check(&vec![0; MAX_BODY + 1]), Err(Error::Size));
    let mut certificate = good.clone();
    certificate[384] = 3;
    assert_eq!(check(&certificate), Err(Error::Destination));
    // ECDSA P-256, P-384, P-521, RSA, Ed25519ph and RedDSA.
    for kind in [1u16, 2, 3, 4, 5, 6, 8, 11] {
        let mut wire = good.clone();
        wire[387..389].copy_from_slice(&kind.to_be_bytes());
        assert_eq!(check(&wire), Err(Error::SignatureType), "type {kind}");
    }
}

#[test]
fn a_datagram1_another_destination_carried_is_refused_before_its_signature() {
    let good = java_make(5, b"get_peers");
    assert_eq!(
        Datagram1::verify_from(&good, local(6).hash()).map(|_| ()),
        Err(Error::Sender)
    );
    // The signer is compared first: a bad signature from the wrong carrier
    // is refused as carried, not checked.
    let mut forged = good.clone();
    forged[391] ^= 1;
    assert_eq!(
        Datagram1::verify_from(&forged, local(6).hash()).map(|_| ()),
        Err(Error::Sender)
    );
    assert_eq!(
        Datagram1::verify_from(&forged, local(5).hash()).map(|_| ()),
        Err(Error::Signature)
    );
}

#[test]
fn datagram1_size_is_bounded_on_send() {
    let local = local(5);
    let room = MAX_BODY - 391 - 64;
    let max = Datagram1::encode(&local, &vec![0; room]).unwrap();
    assert_eq!(max.len(), MAX_BODY);
    assert!(Datagram1::verify(&max).is_ok());
    assert_eq!(
        Datagram1::encode(&local, &vec![0; room + 1]).unwrap_err(),
        Error::Size
    );
}

#[test]
fn an_envelope_is_written_without_its_body() {
    let envelope = unwrap(&wrap(Kind::Raw, 1, 2, b"peer.b32.i2p").unwrap()).unwrap();
    let written = format!("{envelope:?}");
    assert!(written.contains("body_len: 12"), "{written}");
    for secret in ["peer", "112", "101"] {
        assert!(!written.contains(secret), "{secret} in {written}");
    }
}
