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

#[test]
fn protocol_numbers_are_those_of_the_datagram_specification() {
    assert_eq!(Kind::Raw.protocol(), 18);
    assert_eq!(Kind::Datagram2.protocol(), 19);
    assert_eq!(Kind::Datagram3.protocol(), 20);
    for kind in [Kind::Raw, Kind::Datagram2, Kind::Datagram3] {
        assert_eq!(Kind::from_protocol(kind.protocol()), Some(kind));
    }
    // Streaming and Datagram1 are not datagrams read here.
    for other in [0, 6, 17, 21, 255] {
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
    for kind in [Kind::Raw, Kind::Datagram2, Kind::Datagram3] {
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

    for protocol in [6, 17, 21] {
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
