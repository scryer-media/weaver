// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use ::zip::unstable::write::FileOptionsExt;

const PASSWORD: &str = "zip-test-passphrase";

fn encrypted(plain: &[u8]) -> Vec<u8> {
    let mut archive = write(&[Entry::File("alpha.bin", plain, stored())]);
    let end = records::find_end(&archive).unwrap();
    let central = end.offset as usize;
    let data = records::local_len(&archive).unwrap() as usize;
    archive[6..8].copy_from_slice(&1u16.to_le_bytes());
    archive[18..22].copy_from_slice(&(plain.len() as u32 + 12).to_le_bytes());
    archive[central + 8..central + 10].copy_from_slice(&1u16.to_le_bytes());
    archive[central + 20..central + 24].copy_from_slice(&(plain.len() as u32 + 12).to_le_bytes());
    archive[end.at as usize + 16..end.at as usize + 20]
        .copy_from_slice(&(central as u32 + 12).to_le_bytes());
    let cipher = super::super::crypto::encrypt_fixture(PASSWORD, plain);
    archive.splice(data..data + plain.len(), cipher);
    // The independent library reader checks the fixture and its CRC.
    let mut reader = ::zip::ZipArchive::new(Cursor::new(&archive)).unwrap();
    let mut member = reader.by_index_decrypt(0, PASSWORD.as_bytes()).unwrap();
    let mut decoded = Vec::new();
    std::io::Read::read_to_end(&mut member, &mut decoded).unwrap();
    assert!(decoded == plain);
    drop(member);
    drop(reader);
    archive
}

fn encrypted_descriptor(plain: &[u8]) -> Vec<u8> {
    let mut archive = encrypted(plain);
    let end = records::find_end(&archive).unwrap();
    let central = end.offset as usize;
    let data = records::local_len(&archive).unwrap() as usize;
    archive[6..8].copy_from_slice(&9u16.to_le_bytes());
    archive[10..12].fill(0);
    archive[central + 8..central + 10].copy_from_slice(&9u16.to_le_bytes());
    archive[central + 12..central + 14].fill(0);
    let cipher = super::super::crypto::encrypt_fixture_with_check(PASSWORD, plain, 0);
    archive[data..central].copy_from_slice(&cipher);
    archive[end.at as usize + 16..end.at as usize + 20]
        .copy_from_slice(&(central as u32 + 16).to_le_bytes());
    let mut descriptor = 0x0807_4b50u32.to_le_bytes().to_vec();
    descriptor.extend(crate::grid::crc32(plain).to_le_bytes());
    descriptor.extend((plain.len() as u32 + 12).to_le_bytes());
    descriptor.extend((plain.len() as u32).to_le_bytes());
    archive.splice(central..central, descriptor);
    archive
}

fn offer(owner: &mut Owner, password: &str) {
    let mut out = Vec::new();
    owner.object.offer_password(password, &mut out);
    owner.apply(out);
    owner.settle();
}

fn false_password(archive: &[u8]) -> String {
    use zeroize::Zeroizing;
    let header = records::local(archive).unwrap();
    let data = records::local_len(archive).unwrap() as usize;
    let encrypted_header: [u8; 12] = *archive[data..data + 12].as_array().unwrap();
    (0..65_536)
        .map(|index| format!("candidate-{index}"))
        .find(|password| {
            let mut cipher = super::super::crypto::Cipher::new(&header);
            cipher.header = Some(encrypted_header);
            cipher.unlock(&[Zeroizing::new(password.clone())], Provenance::Fresh)
        })
        .expect("a deterministic candidate passes the one-byte check")
}

#[test]
fn zipcrypto_streams_plaintext_before_the_remaining_ciphertext_arrives() {
    let plain = payload(81, 200_003);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, start + 4096));
    assert!(
        !owner.members.is_empty(),
        "{:?}; {:?}",
        owner.said,
        records::local(&archive)
    );
    assert!(owner.member("alpha.bin").bytes == plain[..4096]);
    assert!(!owner.member("alpha.bin").closed);
    owner.deliver(0, ByteRange::new(start + 4096, archive.len() as u64));
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_)))
    );
}

#[test]
fn zipcrypto_sparse_pieces_wait_for_the_prefix_and_reproduce_the_ciphertext() {
    let plain = payload(82, 210_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(120_000, 160_000));
    owner.deliver(0, ByteRange::new(80_000, 120_000));
    owner.deliver(0, ByteRange::new(0, start + 4096));
    owner.deliver(0, ByteRange::new(start + 4096, 80_000));
    owner.deliver(0, ByteRange::new(160_000, archive.len() as u64));
    owner.close(0);
    assert!(
        owner.member("alpha.bin").bytes == plain,
        "len={} closed={} said={:?}",
        owner.member("alpha.bin").bytes.len(),
        owner.member("alpha.bin").closed,
        owner.said
    );
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert_eq!(owner.held(), 0);
}

#[test]
fn held_zipcrypto_ciphertext_waits_for_its_loan_and_survives_a_restart() {
    let plain = payload(91, 230_011);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    owner.lend_late = true;
    offer(&mut owner, PASSWORD);
    // Nothing of the delivery is deciphered on the loop: it waits for the
    // loan. Anything else that reaches the object would run it first.
    owner.arrive(0, ByteRange::new(0, start + 100_000));
    assert!(owner.object.work_due());
    assert!(owner.members.get(&0).is_none_or(|got| got.bytes.is_empty()));
    // A restart before the loan finds the ciphertext in the facts and no
    // keys: it waits until the password is offered again, whose keys are
    // proved while the member has said nothing.
    owner.restore();
    assert!(!owner.object.work_due());
    let mut out = Vec::new();
    owner.object.offer_password(PASSWORD, &mut out);
    owner.apply(out);
    assert!(owner.object.work_due());
    owner.work();
    owner.deliver(0, ByteRange::new(start + 100_000, archive.len() as u64));
    owner.work();
    owner.close(0);
    assert!(
        owner.member("alpha.bin").bytes == plain,
        "len={} cov={:?} replays={} said={:?}",
        owner.member("alpha.bin").bytes.len(),
        owner.member("alpha.bin").coverage,
        owner.replays,
        owner.said
    );
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(!owner.object.work_due());
}

// Eight articles of a stored entry, each arriving while the object is out
// for none of them: every part waits behind the one before it, and the keys
// run over them all on the pool.
#[test]
fn articles_in_order_wait_for_the_loan_and_are_deciphered_away_from_the_loop() {
    let plain = payload(93, 240_017);
    let archive = encrypted(&plain);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.lend_late = true;
    offer(&mut owner, PASSWORD);
    let length = archive.len() as u64;
    let article = length.div_ceil(8);
    for index in 0..8 {
        let start = index * article;
        owner.deliver(0, ByteRange::new(start, (start + article).min(length)));
    }
    let on_the_loop = owner.emitted;
    assert!(owner.object.work_due());
    owner.work();
    let in_work = owner.emitted - on_the_loop;
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert_eq!(
        (on_the_loop, in_work),
        (0, plain.len() as u64),
        "said={:?}",
        owner.said
    );
}

// What the object holds for its keys is capped at 64 MiB as built.
#[test]
fn the_ciphertext_held_for_the_keys_is_capped_at_64_mib() {
    assert_eq!(super::super::counting::CAP_BUILT, 64 * 1024 * 1024);
}

// The cap the fixtures below run under: two of their articles' ciphertext,
// not three.
const SMALL_CAP: u64 = 70_000;

// An entry of eight articles, each about 30 KB of ciphertext, in an owner
// that lends nothing until told, the cap at `SMALL_CAP`.
fn capped(seed: u64) -> (Vec<u8>, Vec<u8>, u64, Owner) {
    super::super::counting::cap_here(SMALL_CAP);
    let plain = payload(seed, 240_017);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.lend_late = true;
    offer(&mut owner, PASSWORD);
    (plain, archive, start, owner)
}

// The article `index` of eight.
fn article(archive: &[u8], index: u64) -> ByteRange {
    let length = archive.len() as u64;
    let article = length.div_ceil(8);
    ByteRange::new(index * article, ((index + 1) * article).min(length))
}

// The keys run over what is held, and what the owner holds comes back as
// the object places it, until nothing is due; then the volume closes.
fn drain(owner: &mut Owner) {
    while owner.object.work_due() {
        owner.work();
        owner.settle();
    }
    owner.close(0);
}

fn assert_whole(owner: &Owner, plain: &[u8], archive: &[u8]) {
    let got = owner.member("alpha.bin");
    assert!(
        got.bytes == plain,
        "len={} said={:?}",
        got.bytes.len(),
        owner.said
    );
    // A cipher member closes only on its CRC intact.
    assert!(got.closed, "{:?}", owner.said);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Damaged { .. })),
        "{:?}",
        owner.said
    );
    assert!(owner.posted(0).as_deref() == Some(archive));
    assert!(super::super::counting::queued_most_here() <= SMALL_CAP);
}

// Crossing the cap asks for nothing again: the member is deciphered once,
// every byte of it, and closes from that one pass.
fn assert_once(owner: &Owner, plain: &[u8], deciphered: u64) {
    let again: Vec<_> = owner
        .said
        .iter()
        .filter(|emit| matches!(emit, Emit::Again { .. }))
        .collect();
    assert!(again.is_empty(), "{again:?}");
    assert_eq!(owner.replays, 0);
    assert_eq!(
        super::super::counting::deciphered_here() - deciphered,
        plain.len() as u64
    );
}

// In order, with the keys never run: the object holds no more than the cap
// for them, deciphers nothing as the articles come, and places the rest of
// the ciphertext as its owner's to hold. Run, the keys reach what the owner
// held, which comes back and is deciphered in order, CRC intact.
#[test]
fn ciphertext_past_the_cap_waits_with_its_owner_and_comes_back_in_order() {
    use super::super::counting;
    let (plain, archive, start, mut owner) = capped(96);
    let deciphered = counting::deciphered_here();
    for index in 0..8 {
        owner.deliver(0, article(&archive, index));
    }
    assert_eq!(
        counting::deciphered_here(),
        deciphered,
        "deciphered on the loop"
    );
    assert!(owner.object.work_due());
    let queued = owner.object.queued();
    assert!(queued > 0 && queued <= SMALL_CAP, "{queued}");
    assert!(counting::queued_most_here() <= SMALL_CAP);
    // Every byte of the member past what is held for the keys is its
    // owner's: none is placed in the member.
    let mut placements = Vec::new();
    owner.object.locate(
        VolumeIndex(0),
        ByteRange::new(start + queued, start + plain.len() as u64),
        &mut placements,
    );
    assert!(
        placements
            .iter()
            .all(|placement| !matches!(placement, weaver_graph::Placement::Member { .. })),
        "{placements:?}"
    );
    assert!(owner.held_bytes() > 0);
    drain(&mut owner);
    assert_whole(&owner, &plain, &archive);
    assert_once(&owner, &plain, deciphered);
}

// An article that comes before the one ahead of it, past the cap, waits
// with its owner too, and the member still comes in order.
#[test]
fn a_wrong_order_arrival_past_the_cap_deciphers_in_order() {
    let (plain, archive, _, mut owner) = capped(97);
    let deciphered = super::super::counting::deciphered_here();
    for index in [0, 1, 3, 2, 4, 6, 5, 7] {
        owner.deliver(0, article(&archive, index));
    }
    assert_eq!(super::super::counting::deciphered_here(), deciphered);
    drain(&mut owner);
    assert_whole(&owner, &plain, &archive);
    assert_once(&owner, &plain, deciphered);
}

// The second article arrived damaged and was held for the keys; the ones
// after it parked at the cap. The keys run over what was held, and before
// the owner hands anything back a repair arrives from inside the second
// article across into the parked third: it is heard at once, what the
// owner held of it is the repair's now, and the member comes whole.
#[test]
fn a_repair_across_the_cap_boundary_deciphers_correctly() {
    let (plain, archive, _, mut owner) = capped(98);
    let second = article(&archive, 1);
    let mut damaged = archive[second.start as usize..second.end as usize].to_vec();
    damaged[1000] ^= 0x5a;
    owner.deliver(0, article(&archive, 0));
    owner.deliver_as(0, second, Provenance::Damaged, Some(&damaged));
    for index in 2..8 {
        owner.deliver(0, article(&archive, index));
    }
    assert!(owner.object.queued() > 0);
    owner.work();
    assert_eq!(owner.object.queued(), 0);
    let third = article(&archive, 2);
    let across = ByteRange::new(second.start, third.start + third.len() / 2);
    owner.deliver_as(0, across, Provenance::Repaired, None);
    drain(&mut owner);
    assert_whole(&owner, &plain, &archive);
    // Only the repair is heard again: crossing the cap asks for nothing.
    let again: Vec<_> = owner
        .said
        .iter()
        .filter(|emit| matches!(emit, Emit::Again { range, .. } if range.start < second.start))
        .collect();
    assert!(again.is_empty(), "{again:?}");
}

// Two encrypted members, the first's keys sent back to before what it holds
// for them while that fills the cap: what it holds cannot run until its
// article comes again, and stays held, not let go. The second's parts wait
// with the owner meanwhile, and every byte of both still comes, in order,
// once the article does.
#[test]
fn a_member_held_up_behind_another_at_the_cap_still_comes() {
    use super::super::counting;
    counting::cap_here(SMALL_CAP);
    let zeta = payload(99, 150_011);
    let beta = payload(100, 200_003);
    let options = stored()
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let archive = write(&[
        Entry::File("zeta.bin", &zeta, options),
        Entry::File("beta.bin", &beta, options),
    ]);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.lend_late = true;
    offer(&mut owner, PASSWORD);
    let length = archive.len() as u64;
    let piece = 25_000;
    let pieces: Vec<ByteRange> = (0..length.div_ceil(piece))
        .map(|index| ByteRange::new(index * piece, ((index + 1) * piece).min(length)))
        .collect();
    // The directory first, so both entries are known as their data comes.
    let (tail, front) = pieces.split_last().unwrap();
    owner.deliver(0, *tail);
    // The first member's front, its keys run over it, and then what fills
    // the cap behind it.
    owner.deliver(0, front[0]);
    owner.work();
    for range in &front[1..5] {
        owner.deliver(0, *range);
    }
    assert_eq!(owner.object.queued(), SMALL_CAP);
    // Its first article goes back for another copy: its keys go back
    // before what it holds, which cannot run until the article comes again.
    owner.send_back(VolumeIndex(0), front[0]);
    assert!(!owner.object.work_due());
    for range in &front[5..] {
        owner.deliver(0, *range);
    }
    // Nothing of the second is said while the first's parts fill the cap:
    // its ciphertext waits with the owner, and nothing held was let go.
    assert!(owner.member("beta.bin").coverage.runs().next().is_none());
    assert!(owner.held_bytes() > SMALL_CAP);
    assert_eq!(owner.object.queued(), SMALL_CAP);
    assert!(counting::queued_most_here() <= SMALL_CAP);
    owner.deliver(0, front[0]);
    drain(&mut owner);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. })),
        "{:?}",
        owner.said
    );
    assert!(owner.member("zeta.bin").bytes == zeta, "{:?}", owner.said);
    assert!(owner.member("beta.bin").bytes == beta, "{:?}", owner.said);
    assert!(owner.member("zeta.bin").closed && owner.member("beta.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(counting::queued_most_here() <= SMALL_CAP);
}

// A restart with the cap reached and the rest parked with the owner: the
// facts bring back what was held for the keys, with no keys, and once the
// password is offered again every byte comes, in order, CRC intact.
#[test]
fn a_restore_with_the_cap_reached_and_bytes_parked_comes_whole() {
    let (plain, archive, _, mut owner) = capped(101);
    for index in 0..8 {
        owner.deliver(0, article(&archive, index));
    }
    assert!(owner.object.queued() > 0);
    assert!(owner.held_bytes() > 0);
    owner.restore();
    offer(&mut owner, PASSWORD);
    drain(&mut owner);
    assert_whole(&owner, &plain, &archive);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. })),
        "{:?}",
        owner.said
    );
}

// Facts holding ciphertext for a member the map does not give, or past its
// entry's end, are facts no object could have written.
#[test]
fn held_ciphertext_outside_the_map_is_impossible() {
    use weaver_graph::Durable;
    let plain = payload(94, 120_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let mut owner = Owner::single(Zip::new(), archive);
    owner.lend_late = true;
    offer(&mut owner, PASSWORD);
    owner.arrive(0, ByteRange::new(0, start + 50_000));
    assert!(owner.object.work_due());
    assert_eq!(owner.object.impossible(), None);
    owner.object.held[0].member = 7;
    assert!(owner.object.impossible().is_some());
    owner.object.held[0].member = 0;
    assert_eq!(owner.object.impossible(), None);
    owner.object.held[0].offset = plain.len() as u64;
    assert!(owner.object.impossible().is_some());
}

#[test]
fn a_part_that_cannot_wait_runs_what_its_member_holds_first() {
    let plain = payload(92, 210_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.lend_late = true;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, start + 4096));
    owner.deliver(0, ByteRange::new(start + 4096, 80_000));
    assert!(owner.object.work_due());
    owner.deliver(0, ByteRange::new(120_000, 160_000));
    owner.deliver(0, ByteRange::new(80_000, 120_000));
    owner.work();
    owner.deliver(0, ByteRange::new(160_000, archive.len() as u64));
    owner.work();
    owner.close(0);
    assert!(
        owner.member("alpha.bin").bytes == plain,
        "len={} said={:?}",
        owner.member("alpha.bin").bytes.len(),
        owner.said
    );
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn zipcrypto_rejects_a_wrong_password_and_opens_with_the_next() {
    let plain = payload(83, 170_011);
    let archive = encrypted(&plain);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, "incorrect-passphrase");
    owner.whole(4096);
    assert!(!owner.member("alpha.bin").closed);
    assert!(owner.said.contains(&Emit::NeedsPassword));
    offer(&mut owner, PASSWORD);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn zipcrypto_restores_without_secret_keys_and_rederives_them_from_plaintext() {
    let plain = payload(84, 220_003);
    let archive = encrypted(&plain);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, 100_000));
    let saved = rmp_serde::to_vec(&owner.object).unwrap();
    assert!(
        !saved
            .windows(PASSWORD.len())
            .any(|part| part == PASSWORD.as_bytes())
    );
    owner.object = rmp_serde::from_slice(&saved).unwrap();
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(100_000, archive.len() as u64));
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn stored_plain_encrypted_and_empty_entries_share_the_zip_map() {
    let alpha = payload(85, 100_003);
    let beta = payload(86, 130_007);
    let options = stored()
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let archive = write(&[
        Entry::File("alpha.bin", &alpha, stored()),
        Entry::File("beta.bin", &beta, options),
        Entry::File("empty.bin", &[], options),
    ]);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").bytes == alpha);
    assert!(owner.member("beta.bin").bytes == beta);
    assert!(owner.member("empty.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn zipcrypto_retries_a_password_that_passes_its_one_byte_header_check() {
    let plain = payload(87, 90_003);
    let archive = encrypted(&plain);
    let false_password = false_password(&archive);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, &false_password);
    owner.whole(4096);
    assert!(!owner.member("alpha.bin").closed);
    assert!(owner.said.contains(&Emit::NeedsPassword));
    offer(&mut owner, PASSWORD);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(owner.said.contains(&Emit::Retract(MemberId(0))));
}

#[test]
fn repairing_a_zipcrypto_prefix_replays_its_feedback_suffix_before_closing() {
    let plain = payload(88, 180_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let mut damaged = archive.clone();
    damaged[start as usize + 20] ^= 0x5a;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, start + 20));
    owner.deliver_as(
        0,
        ByteRange::new(start + 20, start + 21),
        Provenance::Damaged,
        Some(&damaged[start as usize + 20..start as usize + 21]),
    );
    owner.deliver(0, ByteRange::new(start + 21, archive.len() as u64));
    assert!(!owner.member("alpha.bin").closed);
    assert!(owner.member("alpha.bin").bytes != plain);
    owner.deliver(0, ByteRange::new(start + 20, start + 21));
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed, "{:?}", owner.said);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn zipcrypto_inverse_postings_are_sparse_and_survive_live_key_invalidation() {
    use weaver_graph::Placement;
    let plain = payload(89, 200_003);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    let whole = ByteRange::new(0, archive.len() as u64);
    let posted = owner.object.posting(&[(VolumeIndex(0), whole)]);
    owner
        .object
        .unposted(VolumeIndex(0), ByteRange::at(start + 70_003, 11));
    for range in [
        ByteRange::at(start + 130_001, 257),
        ByteRange::new(0, start + 3),
        whole,
        ByteRange::at(start + 64_999, 33),
    ] {
        let mut bytes = Vec::new();
        assert!(posted.posted(
            VolumeIndex(0),
            range,
            &mut |placement, into| {
                match placement {
                    Placement::Member { range, .. } => {
                        into.extend_from_slice(&plain[range.start as usize..range.end as usize])
                    }
                    Placement::Envelope { envelope, range } => {
                        let Some(bytes) = owner.object.envelope(*envelope, *range) else {
                            return false;
                        };
                        into.extend_from_slice(&bytes);
                    }
                    Placement::Held { .. } => return false,
                }
                true
            },
            &mut bytes
        ));
        assert!(bytes == archive[range.start as usize..range.end as usize]);
    }
}

#[test]
fn a_zipcrypto_local_header_starts_without_a_terminal_article_extent() {
    use weaver_graph::{Delivery, Evidenced};
    let plain = payload(90, 100_003);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let mut object = Zip::new();
    let volume = VolumeIndex(crate::zip_engine::naming::LAST);
    object.bound(volume, "alpha.zip", &archive[..32], None);
    object.offer_password(PASSWORD, &mut Vec::new());
    let mut out = Vec::new();
    object.deliver(
        Delivery {
            volume,
            offset: 0,
            bytes: &Evidenced::from(archive[..start as usize + 4096].to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut out,
    );
    // The front waits for its keys away from the loop, as the owner lends
    // the object out for it.
    assert!(object.work_due());
    object.work(&mut out);
    assert!(out.iter().any(
        |emit| matches!(emit, Emit::Bytes { offset: 0, bytes, .. } if bytes[..] == plain[..4096])
    ));
    assert!(
        !out.iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_) | Emit::Refuse(_)))
    );
}

#[test]
fn zipcrypto_compression_falls_back_for_compression_and_unknown_local_sizes_for_extent() {
    let plain = payload(91, 20_003);
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let mut owner = Owner::single(
        Zip::new(),
        write(&[Entry::File("alpha.bin", &plain, options)]),
    );
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::Compressed)]);
    let options = stored()
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let mut owner = Owner::single(
        Zip::new(),
        write(&[Entry::File("alpha.bin", &plain, options)]),
    );
    owner.pull = Pull::Unseekable;
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::UnboundedEntry)]);
}

#[test]
fn completed_zipcrypto_restore_skips_an_earlier_false_positive_candidate() {
    let plain = payload(92, 100_003);
    let archive = encrypted(&plain);
    let wrong = false_password(&archive);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, &wrong);
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").closed);
    let saved = rmp_serde::to_vec(&owner.object).unwrap();
    owner.object = rmp_serde::from_slice(&saved).unwrap();
    offer(&mut owner, PASSWORD);
    assert!(owner.posted(0) == Some(archive.clone()));
    owner.object = rmp_serde::from_slice(&saved).unwrap();
    offer(&mut owner, &wrong);
    offer(&mut owner, PASSWORD);
    // An inverse read must prove the selected candidate before returning
    // ciphertext, even when no new delivery drove the restored store.
    assert!(owner.posted(0) == Some(archive.clone()));
    owner.deliver(0, ByteRange::new(80_000, 84_096));
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn partial_zipcrypto_restore_retries_the_original_false_positive_after_full_crc() {
    let plain = payload(93, 180_007);
    let archive = encrypted(&plain);
    let wrong = false_password(&archive);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, &wrong);
    owner.deliver(0, ByteRange::new(0, 80_000));
    assert!(!owner.member("alpha.bin").closed);
    assert!(owner.member("alpha.bin").bytes != plain[..owner.member("alpha.bin").bytes.len()]);
    owner.object = rmp_serde::from_slice(&rmp_serde::to_vec(&owner.object).unwrap()).unwrap();
    offer(&mut owner, &wrong);
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(80_000, archive.len() as u64));
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn a_changed_candidate_list_after_partial_restore_never_fabricates_ciphertext() {
    let plain = payload(94, 180_007);
    let archive = encrypted(&plain);
    let wrong = false_password(&archive);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, &wrong);
    owner.deliver(0, ByteRange::new(0, 80_000));
    owner.object = rmp_serde::from_slice(&rmp_serde::to_vec(&owner.object).unwrap()).unwrap();
    offer(&mut owner, PASSWORD);
    let mut recovered = Vec::new();
    assert!(!owner.read_posted(VolumeIndex(0), ByteRange::new(0, 80_000), &mut recovered));
    assert!(!owner.member("alpha.bin").closed);
}

#[test]
fn zipcrypto_spanned_volumes_reproduce_every_original_volume() {
    let plain = payload(95, 190_003);
    let volumes = spanned(&encrypted(&plain), 3);
    let mut owner = Owner::new(Zip::new(), volumes.clone());
    offer(&mut owner, PASSWORD);
    for volume in [2, 0, 1] {
        owner.frames(volume, 4096);
    }
    for volume in [2, 0, 1] {
        owner.close(volume);
    }
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    for (volume, (_, bytes)) in volumes.into_iter().enumerate() {
        assert!(owner.posted(volume) == Some(bytes));
    }
}

#[test]
fn zipcrypto_metadata_mismatch_and_strong_encryption_are_explicit_fallbacks() {
    let plain = payload(96, 100_003);
    let mut archive = encrypted(&plain);
    let central = records::find_end(&archive).unwrap().offset as usize;
    archive[14] ^= 1;
    let mut owner = Owner::single(Zip::new(), archive);
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.said.contains(&Emit::NeedsEngine(Why::Unsupported)));
    let mut archive = encrypted(&plain);
    archive[6..8].copy_from_slice(&65u16.to_le_bytes());
    archive[central + 8..central + 10].copy_from_slice(&65u16.to_le_bytes());
    let mut owner = Owner::single(Zip::new(), archive);
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::Unsupported)]);
}

#[test]
fn known_size_zipcrypto_with_descriptor_streams_before_its_tail() {
    let plain = payload(97, 200_003);
    let archive = encrypted_descriptor(&plain);
    let data = records::local_len(&archive).unwrap() + 12;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, data + 4096));
    assert!(owner.member("alpha.bin").bytes == plain[..4096]);
    assert!(!owner.member("alpha.bin").closed);
    owner.deliver(0, ByteRange::new(data + 4096, archive.len() as u64));
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive.clone()));
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_)))
    );
    let mut reader = ::zip::ZipArchive::new(Cursor::new(archive)).unwrap();
    let mut member = reader.by_index_decrypt(0, PASSWORD.as_bytes()).unwrap();
    let mut decoded = Vec::new();
    std::io::Read::read_to_end(&mut member, &mut decoded).unwrap();
    assert!(decoded == plain);
}

#[test]
fn known_sizes_with_deferred_crc_wait_for_the_descriptor_without_condemning_the_password() {
    let plain = payload(98, 200_003);
    let mut archive = encrypted_descriptor(&plain);
    let data = records::local_len(&archive).unwrap() + 12;
    let descriptor = data + plain.len() as u64;
    archive[14..18].fill(0);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, descriptor));
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(!owner.member("alpha.bin").closed);
    owner.deliver(0, ByteRange::new(descriptor, archive.len() as u64));
    owner.close(0);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(!owner.said.contains(&Emit::NeedsPassword));
}

#[test]
fn a_pending_zipcrypto_repair_survives_a_checkpoint_before_its_replay() {
    use weaver_graph::{Delivery, Evidenced, Placement};
    let plain = payload(99, 180_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let repair = ByteRange::at(start + 20, 1);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, repair.start));
    owner.deliver_as(
        0,
        repair,
        Provenance::Damaged,
        Some(&[archive[repair.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(repair.end, archive.len() as u64));
    let previous = owner.member("alpha.bin").bytes.clone();
    let mut out = Vec::new();
    owner.object.deliver(
        Delivery {
            volume: VolumeIndex(0),
            offset: repair.start,
            bytes: &Evidenced::from(vec![archive[repair.start as usize]]),
            provenance: Provenance::Fresh,
        },
        &mut |placement, into| {
            if let Placement::Member { range, .. } = placement {
                into.extend_from_slice(&previous[range.start as usize..range.end as usize]);
                true
            } else {
                false
            }
        },
        &mut out,
    );
    assert!(out.iter().any(|emit| matches!(emit, Emit::Again { .. })));
    assert!(
        !owner
            .object
            .map
            .as_ref()
            .unwrap()
            .entry(MemberId(0))
            .unwrap()
            .cipher
            .as_ref()
            .unwrap()
            .pending
            .is_empty()
    );
    owner
        .delivered
        .get_mut(&0)
        .unwrap()
        .write(repair, Provenance::Fresh);
    owner.object = rmp_serde::from_slice(&rmp_serde::to_vec(&owner.object).unwrap()).unwrap();
    offer(&mut owner, PASSWORD);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(
        owner
            .object
            .map
            .as_ref()
            .unwrap()
            .entry(MemberId(0))
            .unwrap()
            .cipher
            .as_ref()
            .unwrap()
            .pending
            .is_empty()
    );
}

fn payload_with_crc(target: u32) -> Vec<u8> {
    let mut plain = payload(100, 10_003);
    let suffix = plain.len();
    plain.extend([0u8; 4]);
    let base = crate::grid::crc32(&plain);
    let mut basis = [(0u32, 0u32); 32];
    for bit in 0..32 {
        plain[suffix + bit / 8] = 1 << (bit % 8);
        let mut value = crate::grid::crc32(&plain) ^ base;
        plain[suffix + bit / 8] = 0;
        let mut mask = 1u32 << bit;
        for pivot in (0..32).rev() {
            if value & (1 << pivot) == 0 {
                continue;
            }
            if basis[pivot].0 == 0 {
                basis[pivot] = (value, mask);
                break;
            }
            value ^= basis[pivot].0;
            mask ^= basis[pivot].1;
        }
    }
    let mut value = target ^ base;
    let mut mask = 0u32;
    for pivot in (0..32).rev() {
        if value & (1 << pivot) != 0 {
            value ^= basis[pivot].0;
            mask ^= basis[pivot].1;
        }
    }
    assert_eq!(value, 0);
    plain[suffix..].copy_from_slice(&mask.to_le_bytes());
    assert_eq!(crate::grid::crc32(&plain), target);
    plain
}

#[test]
fn an_unsigned_descriptor_crc_can_equal_the_optional_signature() {
    let plain = payload_with_crc(0x0807_4b50);
    let mut archive = encrypted_descriptor(&plain);
    let descriptor = records::local_len(&archive).unwrap() as usize + 12 + plain.len();
    let end = records::find_end(&archive).unwrap();
    archive[end.at as usize + 16..end.at as usize + 20]
        .copy_from_slice(&(end.offset as u32 - 4).to_le_bytes());
    archive.drain(descriptor..descriptor + 4);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.whole(257);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(!owner.said.iter().any(|emit| matches!(
        emit,
        Emit::Damaged { .. } | Emit::NeedsEngine(_) | Emit::Refuse(_)
    )));
}

#[test]
fn a_small_zipcrypto_entry_can_use_a_zip64_data_descriptor() {
    let plain = payload(101, 100_003);
    let mut archive = encrypted_descriptor(&plain);
    let local = records::local_len(&archive).unwrap() as usize;
    let old_directory = records::find_end(&archive).unwrap().offset;
    archive[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
    archive[22..26].copy_from_slice(&u32::MAX.to_le_bytes());
    archive[28..30].copy_from_slice(&20u16.to_le_bytes());
    let mut extra = vec![1, 0, 16, 0];
    extra.extend((plain.len() as u64).to_le_bytes());
    extra.extend((plain.len() as u64 + 12).to_le_bytes());
    archive.splice(local..local, extra);
    let descriptor = local + 20 + 12 + plain.len();
    let mut wide = 0x0807_4b50u32.to_le_bytes().to_vec();
    wide.extend(crate::grid::crc32(&plain).to_le_bytes());
    wide.extend((plain.len() as u64 + 12).to_le_bytes());
    wide.extend((plain.len() as u64).to_le_bytes());
    archive.splice(descriptor..descriptor + 16, wide);
    let end = records::find_end(&archive).unwrap();
    archive[end.at as usize + 16..end.at as usize + 20]
        .copy_from_slice(&(old_directory as u32 + 28).to_le_bytes());
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(!owner.said.iter().any(|emit| matches!(
        emit,
        Emit::Damaged { .. } | Emit::NeedsEngine(_) | Emit::Refuse(_)
    )));
}

// A zip64 field in the local header makes the descriptor's sizes 8 bytes
// each though neither size is saturated, as APPNOTE 4.3.9.2 has it.
#[test]
fn a_zip64_field_widens_the_descriptor_whatever_the_sizes() {
    let plain = payload(103, 100_003);
    let mut archive = encrypted_descriptor(&plain);
    let local = records::local_len(&archive).unwrap() as usize;
    let old_directory = records::find_end(&archive).unwrap().offset;
    archive[28..30].copy_from_slice(&20u16.to_le_bytes());
    let mut extra = vec![1, 0, 16, 0];
    extra.extend((plain.len() as u64).to_le_bytes());
    extra.extend((plain.len() as u64 + 12).to_le_bytes());
    archive.splice(local..local, extra);
    let descriptor = local + 20 + 12 + plain.len();
    let mut wide = 0x0807_4b50u32.to_le_bytes().to_vec();
    wide.extend(crate::grid::crc32(&plain).to_le_bytes());
    wide.extend((plain.len() as u64 + 12).to_le_bytes());
    wide.extend((plain.len() as u64).to_le_bytes());
    archive.splice(descriptor..descriptor + 16, wide);
    let end = records::find_end(&archive).unwrap();
    archive[end.at as usize + 16..end.at as usize + 20]
        .copy_from_slice(&(old_directory as u32 + 28).to_le_bytes());
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    assert!(!owner.said.iter().any(|emit| matches!(
        emit,
        Emit::Damaged { .. } | Emit::NeedsEngine(_) | Emit::Refuse(_)
    )));
}

// A directory entry flagged encrypted, its twelve-byte encryption header
// for data: a directory holds no bytes to decrypt, so it closes with no
// password asked for, and its header is the envelope's.
fn encrypted_directory() -> Vec<u8> {
    let mut archive = write(&[Entry::Dir("folder/")]);
    let end = records::find_end(&archive).unwrap();
    let central = end.offset as usize;
    let data = records::local_len(&archive).unwrap() as usize;
    archive[6..8].copy_from_slice(&1u16.to_le_bytes());
    archive[18..22].copy_from_slice(&12u32.to_le_bytes());
    archive[central + 8..central + 10].copy_from_slice(&1u16.to_le_bytes());
    archive[central + 20..central + 24].copy_from_slice(&12u32.to_le_bytes());
    archive[end.at as usize + 16..end.at as usize + 20]
        .copy_from_slice(&(central as u32 + 12).to_le_bytes());
    let header = super::super::crypto::encrypt_fixture(PASSWORD, b"");
    assert_eq!(header.len(), 12);
    archive.splice(data..data, header);
    archive
}

#[test]
fn an_encrypted_directory_entry_closes_without_a_password() {
    for pull in [Pull::Moved(1), Pull::Unseekable] {
        let archive = encrypted_directory();
        let mut owner = Owner::single(Zip::new(), archive.clone());
        owner.pull = pull;
        owner.whole(4096);
        assert!(owner.member("folder/").closed, "{pull:?}");
        assert!(
            !owner.said.contains(&Emit::NeedsPassword),
            "{:?}",
            owner.said
        );
        assert!(owner.posted(0) == Some(archive));
    }
}

#[test]
fn an_inverse_frontier_is_bound_to_the_candidate_that_produced_it() {
    use weaver_graph::{Coverage, Placement};
    use zeroize::Zeroizing;
    let plain = payload(102, 100_003);
    let archive = encrypted(&plain);
    let wrong = false_password(&archive);
    let data = records::local_len(&archive).unwrap() as usize;
    let mut cipher = super::super::crypto::Cipher::new(&records::local(&archive).unwrap());
    cipher.header = Some(*archive[data..data + 12].as_array().unwrap());
    assert!(cipher.unlock(&[Zeroizing::new(wrong.clone())], Provenance::Fresh));
    let wrong_plain = std::sync::Arc::make_mut(cipher.open.as_mut().unwrap())
        .decrypt(
            0,
            &archive[data + 12..data + 12 + plain.len()],
            Provenance::Fresh,
            &Coverage::new(),
            &mut |_, _| false,
        )
        .unwrap()
        .0;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, &wrong);
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    let body = ByteRange::at(data as u64 + 12, plain.len() as u64);
    let posted = owner.object.posting(&[(VolumeIndex(0), body)]);
    for (offset, source) in [(0u64, &wrong_plain), (4096, &plain)] {
        let range = ByteRange::at(body.start + offset, 4096);
        let mut output = Vec::new();
        assert!(posted.posted(
            VolumeIndex(0),
            range,
            &mut |placement, into| {
                if let Placement::Member { range, .. } = placement {
                    into.extend_from_slice(&source[range.start as usize..range.end as usize]);
                    true
                } else {
                    false
                }
            },
            &mut output
        ));
        assert!(output == archive[range.start as usize..range.end as usize]);
    }
}

#[test]
fn a_repaired_zipcrypto_header_rechecks_rejected_passwords() {
    let plain = payload(103, 200_003);
    let archive = encrypted(&plain);
    let header = records::local_len(&archive).unwrap();
    let data = header + 12;
    let mut broken = archive[..data as usize].to_vec();
    broken[data as usize - 1] ^= 1;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver_as(0, ByteRange::new(0, data), Provenance::Fresh, Some(&broken));
    assert!(owner.said.contains(&Emit::NeedsPassword));
    owner.deliver_as(0, ByteRange::new(header, data), Provenance::Repaired, None);
    owner.deliver(0, ByteRange::new(data, archive.len() as u64));
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn an_ignored_encrypted_symlink_leaves_the_archive_complete() {
    let plain = payload(104, 1000);
    let options = stored()
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file("feature.mkv", stored()).unwrap();
    writer.write_all(&plain).unwrap();
    writer.add_symlink("link", "feature.mkv", options).unwrap();
    let archive = writer.finish().unwrap().into_inner();
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.whole(4096);
    assert!(owner.member("feature.mkv").closed);
    assert_eq!(owner.member("feature.mkv").bytes, plain);
    let mut out = Vec::new();
    owner
        .object
        .quiet(&crate::testing::Quiet(Vec::new()), &mut out);
    assert!(out.is_empty(), "{out:?}");
    assert!(!owner.said.contains(&Emit::NeedsPassword));
    assert!(owner.posted(0) == Some(archive));
}

fn repaired_header_preserves_posted_ciphertext(restore: bool) {
    use zeroize::Zeroizing;
    let plain = payload(105, 200_003);
    let archive = encrypted(&plain);
    let header = records::local_len(&archive).unwrap() as usize;
    let data = header + 12;
    let mut broken = archive[..data].to_vec();
    broken[header] ^= 1;
    // A damaged header can pass its one-byte password check while giving
    // the payload different keys. Those keys must still seal its plaintext.
    let header_record = records::local(&archive).unwrap();
    let check = (0..=u8::MAX)
        .find(|&check| {
            broken[data - 1] = check;
            let mut cipher = super::super::crypto::Cipher::new(&header_record);
            cipher.header = Some(*broken[header..data].as_array().unwrap());
            cipher.unlock(&[Zeroizing::new(PASSWORD.to_owned())], Provenance::Fresh)
        })
        .unwrap();
    broken[data - 1] = check;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver_as(
        0,
        ByteRange::new(0, data as u64),
        Provenance::Fresh,
        Some(&broken),
    );
    let prefix = ByteRange::new(data as u64, data as u64 + 4096);
    owner.deliver(0, prefix);
    assert!(owner.member("alpha.bin").bytes != plain[..4096]);
    assert!(
        owner
            .member("alpha.bin")
            .coverage
            .covered(ByteRange::new(0, 4096))
    );
    if restore {
        let saved = rmp_serde::to_vec(&owner.object).unwrap();
        owner.object = rmp_serde::from_slice(&saved).unwrap();
        // Repair can arrive before passwords are reoffered after restore.
        owner.deliver_as(
            0,
            ByteRange::new(header as u64, data as u64),
            Provenance::Repaired,
            None,
        );
        assert!(!owner.said.contains(&Emit::NeedsEngine(Why::Unmapped)));
        offer(&mut owner, PASSWORD);
    } else {
        owner.deliver_as(
            0,
            ByteRange::new(header as u64, data as u64),
            Provenance::Repaired,
            None,
        );
    }
    assert!(owner.said.contains(&Emit::NeedsEngine(Why::Unmapped)));
    let mut posted = Vec::new();
    assert!(owner.read_posted(VolumeIndex(0), prefix, &mut posted));
    assert!(posted == archive[prefix.start as usize..prefix.end as usize]);
    let mut posted = Vec::new();
    assert!(owner.read_posted(VolumeIndex(0), ByteRange::new(0, prefix.end), &mut posted));
    assert!(posted == archive[..prefix.end as usize]);
}

#[test]
fn a_repaired_zipcrypto_header_preserves_the_ciphertext_for_the_engine() {
    repaired_header_preserves_posted_ciphertext(false);
}

#[test]
fn a_repaired_zipcrypto_header_after_restore_preserves_the_ciphertext_for_the_engine() {
    repaired_header_preserves_posted_ciphertext(true);
}

#[test]
fn a_restored_ignored_cipher_does_not_require_a_password() {
    let plain = payload(106, 1000);
    let options = stored()
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file("feature.mkv", stored()).unwrap();
    writer.write_all(&plain).unwrap();
    writer.add_symlink("link", "feature.mkv", options).unwrap();
    let archive = writer.finish().unwrap().into_inner();
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.whole(4096);
    // Earlier snapshots kept a cipher even for an entry with no member.
    let ignored = owner
        .object
        .map
        .as_mut()
        .unwrap()
        .entries
        .iter_mut()
        .find(|entry| entry.member.is_none())
        .unwrap();
    ignored.cipher = Some(super::super::crypto::Cipher::new(
        &records::local(&archive).unwrap(),
    ));
    let saved = rmp_serde::to_vec(&owner.object).unwrap();
    owner.object = rmp_serde::from_slice(&saved).unwrap();
    let mut out = Vec::new();
    owner
        .object
        .quiet(&crate::testing::Quiet(Vec::new()), &mut out);
    assert!(out.is_empty(), "{out:?}");
    assert!(owner.member("feature.mkv").closed);
}

#[test]
fn a_verified_wrong_byte_keeps_the_only_passing_password_and_waits_for_repair() {
    let plain = payload(88, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let bad = ByteRange::at(start + 20_000, 1);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, bad.start));
    // Bad as posted, with a good article checksum: verified but wrong.
    owner.deliver_as(
        0,
        bad,
        Provenance::Fresh,
        Some(&[archive[bad.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(bad.end, archive.len() as u64));
    owner.close(0);
    assert!(!owner.member("alpha.bin").closed);
    assert!(
        owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Damaged { .. })),
        "{:?}",
        owner.said
    );
    // The recovery set repairs the byte; the password is not offered again.
    let before = owner.said.len();
    owner.deliver_as(0, bad, Provenance::Repaired, None);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed, "{:?}", owner.said);
    assert!(
        !owner.said[before..].contains(&Emit::NeedsPassword),
        "{:?}",
        owner.said
    );
    assert!(
        !owner.said.contains(&Emit::Retract(MemberId(0))),
        "{:?}",
        owner.said
    );
    let mut out = Vec::new();
    owner
        .object
        .quiet(&crate::testing::Quiet(Vec::new()), &mut out);
    assert!(out.is_empty(), "{out:?}");
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn a_restore_no_offered_candidate_proves_starts_the_member_over() {
    let plain = payload(94, 180_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let wrong = false_password(&archive);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, &wrong);
    owner.deliver(0, ByteRange::new(0, 80_000));
    owner.object = rmp_serde::from_slice(&rmp_serde::to_vec(&owner.object).unwrap()).unwrap();
    let before = owner.said.len();
    // Only the right password now: it does not reproduce what the false
    // positive said, so nothing may be derived from that plaintext.
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(80_000, archive.len() as u64));
    owner.close(0);
    let said = &owner.said[before..];
    assert!(said.contains(&Emit::Retract(MemberId(0))), "{said:?}");
    assert!(said.contains(&Emit::NeedsPassword), "{said:?}");
    assert!(
        said.iter().any(|emit| matches!(
            emit,
            Emit::Damaged { volume: VolumeIndex(0), range }
                if range.start <= start && range.end >= 80_000
        )),
        "{said:?}"
    );
    assert!(!owner.member("alpha.bin").closed);
    assert!(
        owner.member("alpha.bin").bytes.is_empty()
            || owner.member("alpha.bin").bytes[..]
                == plain[..owner.member("alpha.bin").bytes.len()]
    );
    // The recovery brings the damaged ciphertext again.
    owner.deliver_as(0, ByteRange::new(0, 80_000), Provenance::Repaired, None);
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

// A restored member whose plaintext does not reach its front, made under a
// candidate since withdrawn: the front coming fresh under another proves
// nothing of the rest, so no key is derived through that plaintext. The
// member starts over and its ciphertext is fetched again.
#[test]
fn a_restore_without_its_front_never_derives_keys_through_unproven_plaintext() {
    let plain = payload(61, 180_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let wrong = false_password(&archive);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, &wrong);
    owner.deliver(0, ByteRange::new(0, 150_000));
    // The restore holds what the false positive said past the front only.
    owner.object.members[0]
        .coverage
        .erase(ByteRange::new(0, 50_000));
    owner.restore();
    let before = owner.said.len();
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, start + 50_000));
    owner.deliver(0, ByteRange::new(150_000, archive.len() as u64));
    owner.close(0);
    let said = &owner.said[before..];
    assert!(said.contains(&Emit::Retract(MemberId(0))), "{said:?}");
    assert!(
        said.iter().any(|emit| matches!(
            emit,
            Emit::Damaged { volume: VolumeIndex(0), range }
                if range.start <= start + 50_000 && range.end >= 150_000
        )),
        "{said:?}"
    );
    assert!(!owner.member("alpha.bin").closed);
    owner.deliver_as(
        0,
        ByteRange::new(start + 50_000, 150_000),
        Provenance::Repaired,
        None,
    );
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

#[test]
fn an_unproven_partial_restore_continues_without_replaying_the_member() {
    let plain = payload(107, 300_007);
    let archive = encrypted(&plain);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, 200_000));
    owner.restore();
    let before = owner.said.len();
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(200_000, archive.len() as u64));
    owner.close(0);
    // The proof reconstructs the keys from the plaintext in hand: nothing
    // said before the restore is read back or said again.
    assert!(
        !owner.said[before..]
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. } | Emit::Retract(_))),
        "{:?}",
        &owner.said[before..]
    );
    assert_eq!(owner.replays, 0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

// Two damaged bytes, each repaired in turn: each repair replays the member
// from the repaired byte on, never from its front.
#[test]
fn a_zipcrypto_repair_replays_only_from_the_repaired_byte() {
    let plain = payload(88, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let end = start + plain.len() as u64;
    let a = ByteRange::at(start + 20_000, 1);
    let b = ByteRange::at(start + 200_000, 1);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, a.start));
    owner.deliver_as(
        0,
        a,
        Provenance::Damaged,
        Some(&[archive[a.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(a.end, b.start));
    owner.deliver_as(
        0,
        b,
        Provenance::Damaged,
        Some(&[archive[b.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(b.end, archive.len() as u64));
    let agains = |said: &[Emit]| -> Vec<ByteRange> {
        said.iter()
            .filter_map(|emit| match emit {
                Emit::Again { range, .. } => Some(*range),
                _ => None,
            })
            .collect()
    };
    let first = owner.said.len();
    owner.deliver_as(0, a, Provenance::Repaired, None);
    assert_eq!(
        agains(&owner.said[first..]),
        vec![ByteRange::new(a.start, end)]
    );
    let second = owner.said.len();
    owner.deliver_as(0, b, Provenance::Repaired, None);
    assert_eq!(
        agains(&owner.said[second..]),
        vec![ByteRange::new(b.start, end)]
    );
    assert!(
        !owner.said[first..]
            .iter()
            .any(|emit| matches!(emit, Emit::Retract(_) | Emit::NeedsPassword)),
        "{:?}",
        &owner.said[first..]
    );
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

// A range in the middle of a closed member uncovered and said again: the
// keys after it come from it, so uncovering it uncovers the tail after it
// through the member's end, which is read back under the keys it was made
// with and said again with it, and the member closes whole.
#[test]
fn a_partial_uncover_of_a_closed_member_replays_its_tail() {
    let plain = payload(88, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let end = start + plain.len() as u64;
    let window = ByteRange::at(start + 100_000, 4096);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").closed);
    assert_eq!(
        owner.forgets(&[(VolumeIndex(0), window)], false),
        vec![(VolumeIndex(0), ByteRange::new(window.start, end))]
    );
    let replays = owner.replays;
    owner.again(&[(VolumeIndex(0), window)]);
    owner.close(0);
    assert!(owner.replays > replays);
    assert!(owner.object.members[0].closed);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.posted(0) == Some(archive));
}

// The ciphertext of `archive` with one article's bytes wrong, delivered
// with the right copy still to come: the tail after it is decrypted under
// keys fed the wrong plaintext.
fn sent_back(seed: u64) -> (Vec<u8>, Vec<u8>, ByteRange, Owner) {
    let plain = payload(seed, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let window = ByteRange::at(start + 100_000, 4096);
    let wrong: Vec<u8> = archive[window.start as usize..window.end as usize]
        .iter()
        .map(|byte| byte ^ 0x5a)
        .collect();
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, window.start));
    owner.deliver_as(0, window, Provenance::Fresh, Some(&wrong));
    owner.deliver(0, ByteRange::new(window.end, archive.len() as u64));
    assert!(owner.member("alpha.bin").bytes != plain);
    (plain, archive, window, owner)
}

// An article sent back for another copy: the tail after it, read back
// under the keys it was made with before the article is uncovered, waits
// for the right copy, and is said again right once it comes.
#[test]
fn a_sent_back_article_corrects_the_tail_after_it() {
    let (plain, archive, window, mut owner) = sent_back(89);
    let start = records::local_len(&archive).unwrap() + 12;
    owner.send_back(VolumeIndex(0), window);
    // The window and the tail after it are no longer said, and the tail
    // waits, read back, for the keys the right copy makes.
    let member = ByteRange::new(window.start - start, plain.len() as u64);
    assert!(
        owner
            .member("alpha.bin")
            .coverage
            .overlapping(member)
            .next()
            .is_none()
    );
    assert!(
        owner.object.members[0]
            .coverage
            .overlapping(member)
            .next()
            .is_none()
    );
    assert!(!owner.member("alpha.bin").closed);
    owner.deliver(0, window);
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

// A restart between an article sent back and its other copy: what the
// tail's uncover forgot is in the facts, so the copy that comes after the
// restore says the tail again, and the member closes right.
#[test]
fn a_restart_before_a_sent_back_article_comes_again_keeps_the_tail() {
    let (plain, archive, window, mut owner) = sent_back(90);
    owner.send_back(VolumeIndex(0), window);
    owner.restore();
    offer(&mut owner, PASSWORD);
    owner.deliver(0, window);
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

// Ciphertext held past a gap the keys wait at reads back through a posting
// of the whole volume as through one of its own range.
#[test]
fn a_whole_volume_posting_reads_held_ciphertext_past_the_frontier() {
    let plain = payload(88, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let gap = ByteRange::at(start + 100_000, 4096);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, gap.start));
    owner.deliver(0, ByteRange::new(gap.end, archive.len() as u64));
    let after = ByteRange::at(gap.end + 10_000, 4096);
    let expected = &archive[after.start as usize..after.end as usize];
    let mut alone = Vec::new();
    assert!(owner.read_posted(VolumeIndex(0), after, &mut alone));
    assert!(alone == expected);
    let whole = ByteRange::new(0, archive.len() as u64);
    let posting = owner.object.posting(&[(VolumeIndex(0), whole)]);
    let mut through = Vec::new();
    assert!(owner.read_through_posting(posting.as_ref(), VolumeIndex(0), after, &mut through));
    assert!(through == expected);
    // A run from the front across the frontier into the held bytes.
    let across = ByteRange::new(gap.start - 4096, gap.start);
    let mut front = Vec::new();
    assert!(owner.read_through_posting(posting.as_ref(), VolumeIndex(0), across, &mut front));
    assert!(front == archive[across.start as usize..across.end as usize]);
}

// Bytes said already that come again the same are tried without a copy of
// the member's keys and checkpoints, and kept in place.
#[test]
fn a_covered_redelivery_tries_its_bytes_without_copying_the_keys() {
    let plain = payload(90, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").closed);
    let keys = |owner: &Owner| {
        let map = owner.object.map.as_ref().unwrap();
        let cipher = map.entry(MemberId(0)).unwrap().cipher.as_ref().unwrap();
        std::sync::Arc::as_ptr(cipher.open.as_ref().unwrap())
    };
    let before = keys(&owner);
    owner.deliver(0, ByteRange::at(start + 150_000, 4096));
    assert_eq!(keys(&owner), before);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.posted(0) == Some(archive));
}

// A posting over several runs of one member seals them all through one
// share of its coverage and keys, and makes no other candidate's keys
// while the open ones prove the member's front.
#[test]
fn a_posting_shares_one_members_keys_and_tries_no_other_candidate() {
    let plain = payload(91, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, &false_password(&archive));
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").closed);
    let runs = [
        ByteRange::at(start + 10_000, 4096),
        ByteRange::at(start + 200_000, 4096),
    ];
    let posting = owner
        .object
        .posted_over(&runs.map(|range| (VolumeIndex(0), range)));
    assert_eq!(posting.sealed.len(), 2);
    assert!(std::sync::Arc::ptr_eq(
        &posting.sealed[0].keys,
        &posting.sealed[1].keys
    ));
    for range in runs.into_iter().rev() {
        let mut bytes = Vec::new();
        assert!(owner.read_through_posting(&posting, VolumeIndex(0), range, &mut bytes));
        assert!(bytes == archive[range.start as usize..range.end as usize]);
    }
    assert!(posting.sealed[0].keys.alternatives.get().is_none());
}

// Entries whose spans overlap seal overlapping runs of one volume: one
// that starts earlier and reaches further than the run after it still
// answers past that run's end, and bytes both runs hold are read once.
#[test]
fn an_earlier_run_reaching_past_an_overlapping_one_still_answers() {
    let plain = payload(92, 200_003);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").closed);
    let whole = ByteRange::at(start, plain.len() as u64);
    let mut posting = owner.object.posted_over(&[(VolumeIndex(0), whole)]);
    assert_eq!(posting.sealed.len(), 1);
    let inner = ByteRange::at(start + 1_000, 500);
    posting.seal_within(0, inner);
    assert_eq!(posting.sealed.len(), 2);
    for range in [
        ByteRange::at(start + 2_000, 300),
        ByteRange::at(start + 120_000, 4096),
        ByteRange::new(start + 900, start + 1_600),
        ByteRange::new(start + 1_200, start + 1_400),
    ] {
        let mut bytes = Vec::new();
        assert!(owner.read_through_posting(&posting, VolumeIndex(0), range, &mut bytes));
        assert!(
            bytes == archive[range.start as usize..range.end as usize],
            "{range:?}"
        );
    }
}

// A repair in the member's last bytes lies inside the tail the end record
// was searched for in, but in no record the directory read: the map stands,
// and the repair replays from its byte once.
#[test]
fn a_repair_in_the_tail_search_window_keeps_the_map() {
    let plain = payload(88, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let end = start + plain.len() as u64;
    let b = ByteRange::at(start + 250_000, 1);
    assert!(b.start + records::TAIL > archive.len() as u64);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, b.start));
    owner.deliver_as(
        0,
        b,
        Provenance::Damaged,
        Some(&[archive[b.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(b.end, archive.len() as u64));
    let first = owner.said.len();
    owner.deliver_as(0, b, Provenance::Repaired, None);
    let said = &owner.said[first..];
    let agains: Vec<ByteRange> = said
        .iter()
        .filter_map(|emit| match emit {
            Emit::Again { range, .. } => Some(*range),
            _ => None,
        })
        .collect();
    assert_eq!(agains, vec![ByteRange::new(b.start, end)], "{said:?}");
    assert!(
        !said
            .iter()
            .any(|emit| matches!(emit, Emit::Retract(_) | Emit::NeedsPassword)),
        "{said:?}"
    );
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
}

// A second repair that comes before the first one's replay joins it: the
// one replay from the earlier repair carries both.
#[test]
fn zipcrypto_repairs_before_their_replay_are_replayed_once() {
    use weaver_graph::{Delivery, Evidenced, Placement};
    let plain = payload(108, 300_007);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + 12;
    let a = ByteRange::at(start + 20_000, 1);
    let b = ByteRange::at(start + 150_000, 1);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, a.start));
    owner.deliver_as(
        0,
        a,
        Provenance::Damaged,
        Some(&[archive[a.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(a.end, b.start));
    owner.deliver_as(
        0,
        b,
        Provenance::Damaged,
        Some(&[archive[b.start as usize] ^ 0x5a]),
    );
    owner.deliver(0, ByteRange::new(b.end, archive.len() as u64));
    let previous = owner.member("alpha.bin").bytes.clone();
    let repair = |owner: &mut Owner, range: ByteRange| {
        let mut out = Vec::new();
        owner.object.deliver(
            Delivery {
                volume: VolumeIndex(0),
                offset: range.start,
                bytes: &Evidenced::from(archive[range.start as usize..range.end as usize].to_vec()),
                provenance: Provenance::Repaired,
            },
            &mut |placement, into| {
                if let Placement::Member { range, .. } = placement {
                    into.extend_from_slice(&previous[range.start as usize..range.end as usize]);
                    true
                } else {
                    false
                }
            },
            &mut out,
        );
        owner
            .delivered
            .get_mut(&0)
            .unwrap()
            .write(range, Provenance::Repaired);
        out
    };
    let first = repair(&mut owner, a);
    let second = repair(&mut owner, b);
    assert!(first.iter().any(|emit| matches!(emit, Emit::Again { .. })));
    assert!(
        !second.iter().any(|emit| matches!(emit, Emit::Again { .. })),
        "{second:?}"
    );
    owner.apply(first);
    owner.apply(second);
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    let cipher = owner
        .object
        .map
        .as_ref()
        .unwrap()
        .entry(MemberId(0))
        .unwrap();
    assert!(cipher.cipher.as_ref().unwrap().pending.is_empty());
}

// Deliver `range` of the only volume in frames, as articles arrive in order.
fn arrive(owner: &mut Owner, range: ByteRange, frame: u64) {
    let mut start = range.start;
    while start < range.end {
        let end = (start + frame).min(range.end);
        owner.deliver(0, ByteRange::new(start, end));
        start = end;
    }
}

fn no_handoff(owner: &Owner) {
    assert!(
        !owner.said.iter().any(|emit| matches!(
            emit,
            Emit::NeedsEngine(_) | Emit::Refuse(_) | Emit::Retract(_)
        )),
        "{:?}",
        owner.said
    );
}

#[test]
fn a_known_size_zipcrypto_entry_deciphers_from_the_front_while_its_tail_is_bid_for() {
    let plain = payload(120, 200_003);
    let archive = encrypted(&plain);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let total = archive.len() as u64;
    let mut owner = Owner::alone(Zip::new(), archive.clone());
    // The tail is bid for, and nothing above has brought it forward yet.
    owner.pull = Pull::Moved(0);
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, start + 4096));
    assert!(owner.member("alpha.bin").bytes == plain[..4096]);
    assert!(!owner.member("alpha.bin").closed);
    assert!(
        owner.seeks.iter().any(|seek| seek.range.end == total),
        "{:?}",
        owner.seeks
    );
    arrive(&mut owner, ByteRange::new(start + 4096, total), 4096);
    owner.close(0);
    // Every byte is deciphered and said once, on the loan or on the loop.
    assert_eq!(owner.emitted, plain.len() as u64);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    no_handoff(&owner);
}

#[test]
fn a_known_size_zipcrypto_walk_whose_tail_came_first_is_checked_against_it() {
    let plain = payload(123, 200_003);
    let archive = encrypted(&plain);
    let total = archive.len() as u64;
    let mut owner = Owner::alone(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    // The tail is brought forward as soon as it is bid for.
    arrive(&mut owner, ByteRange::new(0, total), 4096);
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    no_handoff(&owner);
}

// A bounded ZipCrypto entry, then a stored one whose local header says its
// sizes only after its data, which the directory says up front.
fn encrypted_then_unbounded(plain: &[u8], other: &[u8]) -> Vec<u8> {
    let single = encrypted(plain);
    let end = records::find_end(&single).unwrap();
    let central = single[end.offset as usize..end.at as usize].to_vec();
    let mut archive = single[..end.offset as usize].to_vec();
    let at = archive.len() as u32;
    let name = b"beta.bin";
    let (crc, len) = (crate::grid::crc32(other), other.len() as u32);
    let u16s = |archive: &mut Vec<u8>, values: &[u16]| {
        values
            .iter()
            .for_each(|value| archive.extend(value.to_le_bytes()))
    };
    archive.extend(0x0403_4b50u32.to_le_bytes());
    u16s(&mut archive, &[20, 1 << 3, 0, 0, 0x21]);
    archive.extend([0u8; 12]);
    u16s(&mut archive, &[name.len() as u16, 0]);
    archive.extend(name);
    archive.extend(other);
    archive.extend(0x0807_4b50u32.to_le_bytes());
    for value in [crc, len, len] {
        archive.extend(value.to_le_bytes());
    }
    let directory = archive.len() as u32;
    archive.extend(&central);
    archive.extend(0x0201_4b50u32.to_le_bytes());
    u16s(&mut archive, &[20, 20, 1 << 3, 0, 0, 0x21]);
    for value in [crc, len, len] {
        archive.extend(value.to_le_bytes());
    }
    u16s(&mut archive, &[name.len() as u16, 0, 0, 0, 0]);
    archive.extend(0u32.to_le_bytes());
    archive.extend(at.to_le_bytes());
    archive.extend(name);
    let size = archive.len() as u32 - directory;
    archive.extend(0x0605_4b50u32.to_le_bytes());
    u16s(&mut archive, &[0, 0, 2, 2]);
    archive.extend(size.to_le_bytes());
    archive.extend(directory.to_le_bytes());
    u16s(&mut archive, &[0]);
    // The independent library reader checks the fixture.
    let mut reader = ::zip::ZipArchive::new(Cursor::new(&archive)).unwrap();
    let mut decoded = Vec::new();
    std::io::Read::read_to_end(
        &mut reader.by_index_decrypt(0, PASSWORD.as_bytes()).unwrap(),
        &mut decoded,
    )
    .unwrap();
    assert!(decoded == plain);
    decoded.clear();
    std::io::Read::read_to_end(&mut reader.by_index(1).unwrap(), &mut decoded).unwrap();
    assert!(decoded == other);
    drop(reader);
    archive
}

#[test]
fn a_walk_that_meets_an_entry_sized_after_its_data_reads_it_from_the_directory() {
    let (plain, other) = (payload(121, 100_003), payload(122, 50_001));
    let archive = encrypted_then_unbounded(&plain, &other);
    let start = records::local_len(&archive).unwrap() + super::super::crypto::HEADER;
    let total = archive.len() as u64;
    let mut owner = Owner::alone(Zip::new(), archive.clone());
    owner.pull = Pull::Moved(0);
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, start + 4096));
    assert!(owner.member("alpha.bin").bytes == plain[..4096]);
    // The tail, bid for, comes whole ahead of the second entry, as its
    // article does.
    let tail = total.saturating_sub(records::TAIL).max(start + 4096);
    owner.deliver(0, ByteRange::new(tail, total));
    arrive(&mut owner, ByteRange::new(start + 4096, tail), 4096);
    owner.close(0);
    assert!(owner.member("alpha.bin").bytes == plain);
    assert!(owner.member("beta.bin").bytes == other);
    assert!(owner.member("alpha.bin").closed && owner.member("beta.bin").closed);
    assert!(owner.posted(0) == Some(archive));
    no_handoff(&owner);
}

#[test]
fn a_walk_without_a_tail_still_gives_an_entry_sized_after_its_data_to_an_engine() {
    let (plain, other) = (payload(124, 100_003), payload(125, 50_001));
    let archive = encrypted_then_unbounded(&plain, &other);
    let total = archive.len() as u64;
    let mut owner = Owner::alone(Zip::new(), archive);
    owner.pull = Pull::Unseekable;
    offer(&mut owner, PASSWORD);
    let beta = owner.volumes[0]
        .1
        .array_windows::<4>()
        .rposition(|window| *window == 0x0403_4b50u32.to_le_bytes())
        .unwrap() as u64;
    // The walk reads the second header, then the rest is lost.
    let header = beta + 30 + 8;
    arrive(&mut owner, ByteRange::new(0, header), 4096);
    let mut out = Vec::new();
    owner.object.volume_lost(
        VolumeIndex(crate::zip_engine::naming::LAST),
        ByteRange::new(header, total),
        &mut out,
    );
    owner.apply(out);
    assert!(
        owner
            .said
            .iter()
            .any(|emit| *emit == Emit::NeedsEngine(Why::UnboundedEntry)),
        "{:?}",
        owner.said
    );
}

// The password comes only once every byte of the member came: what the
// object kept of its ciphertext waits for the loan, which deciphers it
// whole with nothing read.
#[test]
fn ciphertext_kept_before_the_password_is_deciphered_by_the_loan() {
    for frame in [64, 4096] {
        let plain = payload(93, 5_003);
        let archive = encrypted(&plain);
        let mut owner = Owner::single(Zip::new(), archive.clone());
        owner.whole(frame);
        let refetched = owner.refetched.clone();
        assert_eq!(owner.said, vec![Emit::NeedsPassword]);
        assert!(!owner.object.work_due());
        let mut out = Vec::new();
        owner.object.offer_password(PASSWORD, &mut out);
        assert!(owner.object.work_due());
        owner.apply(out);
        owner.settle();
        assert!(owner.member("alpha.bin").bytes == plain, "frame {frame}");
        assert!(owner.member("alpha.bin").closed);
        assert!(owner.posted(0) == Some(archive));
        assert!(!owner.object.work_due());
        // The loan asks for nothing: the ciphertext was kept.
        assert_eq!(owner.refetched, refetched, "frame {frame}");
    }
}

// One-byte stored members, as many as the job's pending run budget, and an
// encrypted member after them: it closes with its bytes, nothing is asked
// for again and nothing is replayed.
#[test]
fn an_encrypted_member_past_the_job_run_budget_closes_without_asking_again() {
    const MEMBERS: usize = 16_384;
    let names: Vec<String> = (0..MEMBERS).map(|at| format!("m{at:05}.bin")).collect();
    let bytes: Vec<[u8; 1]> = (0..MEMBERS).map(|at| [at as u8]).collect();
    let last = payload(90, 70_003);
    let options = stored()
        .with_deprecated_encryption(PASSWORD.as_bytes())
        .unwrap();
    let mut entries: Vec<Entry<'_>> = names
        .iter()
        .zip(&bytes)
        .map(|(name, bytes)| Entry::File(name, bytes, stored()))
        .collect();
    entries.push(Entry::File("last.bin", &last, options));
    let archive = write(&entries);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    offer(&mut owner, PASSWORD);
    owner.whole(65_536);
    let got = owner.member("last.bin");
    assert!(got.closed);
    assert!(got.bytes == last);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. }))
    );
    assert_eq!(owner.replays, 0);
}

// An encrypted member whose grid went past the bound one member's grid
// holds: it closes on its coverage, asks for nothing again, and every byte
// it says carries its CRC32. Its deciphered bytes come in order, with the
// chain's provenance, so they fold into one run: the grid is taken past its
// bound by runs apart offered to it first.
#[test]
fn an_encrypted_member_past_its_run_bound_closes_on_coverage() {
    let plain = payload(91, 9_000);
    let archive = encrypted(&plain);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    for at in 0..=4096 {
        owner.object.grid.offer(
            MemberId(0),
            crate::grid::WHOLE,
            &weaver_graph::Segment {
                range: ByteRange::at(at * 2, 1),
                crc32: 0,
                verified: true,
            },
        );
    }
    assert!(owner.object.grid.dropped(MemberId(0), crate::grid::WHOLE));
    offer(&mut owner, PASSWORD);
    owner.whole(4096);
    assert!(owner.object.grid.dropped(MemberId(0), crate::grid::WHOLE));
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert!(got.bytes == plain);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. }))
    );
    assert_eq!(owner.replays, 0);
    assert!(owner.emitted >= plain.len() as u64);
    assert_eq!(owner.unproven, 0);
}

// An encrypted member whose fold is thrown away past the job's run budget,
// each piece of it over the budget once a damaged frame splits its runs,
// closes on its coverage and asks for nothing again. Said again in order
// with the budget free and a byte of its ciphertext changed, it folds once
// more and is judged on its checksum: damaged.
#[test]
fn an_encrypted_member_dropped_then_said_again_in_order_is_judged_on_its_checksum() {
    use weaver_graph::{Object, Provenance, Segment, VolumeIndex};
    let plain = payload(94, 9_000);
    let archive = encrypted(&plain);
    let length = archive.len() as u64;
    let mut owner = Owner::single(Zip::new(), archive.clone());
    // Only what is delivered here arrives.
    owner.pull = Pull::Moved(0);
    // Other members' runs apart, as many as the job's pending budget holds.
    for other in 1..=4 {
        for at in 0..4096 {
            owner.object.grid.offer(
                MemberId(other),
                crate::grid::WHOLE,
                &Segment {
                    range: ByteRange::at(at * 2, 1),
                    crc32: 0,
                    verified: true,
                },
            );
        }
    }
    assert!(!owner.object.grid.dropped(MemberId(4), crate::grid::WHOLE));
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, 4096));
    owner.deliver_as(0, ByteRange::new(4096, 8192), Provenance::Damaged, None);
    owner.deliver(0, ByteRange::new(8192, length));
    assert!(owner.object.grid.dropped(MemberId(0), crate::grid::WHOLE));
    let whole = ByteRange::new(0, plain.len() as u64);
    assert_eq!(
        owner
            .object
            .grid
            .fold(MemberId(0), crate::grid::WHOLE, 0, whole),
        None
    );
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert!(got.bytes == plain);
    let again = |owner: &Owner| {
        owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. }))
    };
    assert!(!again(&owner));
    // The budget freed, the volume said again in order with one byte of the
    // member's ciphertext changed.
    for other in 1..=4 {
        owner.object.grid.forget(MemberId(other));
    }
    let mut changed = archive.clone();
    changed[5000] ^= 0x5a;
    owner.said.clear();
    owner
        .object
        .unposted(VolumeIndex(0), ByteRange::new(0, length));
    owner.deliver_as(
        0,
        ByteRange::new(0, length),
        Provenance::Fresh,
        Some(&changed),
    );
    assert!(owner.object.grid.dropped(MemberId(0), crate::grid::WHOLE));
    assert!(
        owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Damaged { .. })),
        "{:?}",
        owner.said
    );
    // One password offered: no other candidate to retry, so the damage
    // stands and a password is asked for, a failed check over verified
    // bytes doubting the one in use; nothing closes on damage, as for any
    // encrypted member.
    assert_eq!(owner.said.len(), 2, "{:?}", owner.said);
    assert_eq!(owner.said[0], Emit::NeedsPassword);
    assert!(!again(&owner));
}

// An encrypted member under a candidate that passes the header's check but
// is wrong, its fold thrown away past the job's run budget once unchanged
// bytes said again as repaired split its one run: it closes on its coverage
// with no ruling of its own. The namespace's failed check gives the candidate up for the next one
// that passes, the member is read again under it in order, folds once more
// and closes clean; a second word changes nothing.
#[test]
fn an_encrypted_member_refuted_with_its_fold_dropped_tries_the_next_password() {
    use crate::grid::WHOLE;
    let plain = payload(95, 9_000);
    let archive = encrypted(&plain);
    let wrong = false_password(&archive);
    let start = records::local_len(&archive).unwrap() + 12;
    let end = start + plain.len() as u64;
    let whole = ByteRange::new(0, plain.len() as u64);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    // Other members' runs apart, as many as the job's pending budget holds.
    for other in 1..=4 {
        for at in 0..4096 {
            owner.object.grid.offer(
                MemberId(other),
                WHOLE,
                &weaver_graph::Segment {
                    range: ByteRange::at(at * 2, 1),
                    crc32: 0,
                    verified: true,
                },
            );
        }
    }
    offer(&mut owner, &wrong);
    offer(&mut owner, PASSWORD);
    owner.deliver(0, ByteRange::new(0, end - 1));
    assert!(!owner.object.grid.dropped(MemberId(0), WHOLE));
    owner.deliver_as(
        0,
        ByteRange::at(start + 4000, 1),
        Provenance::Repaired,
        None,
    );
    owner.deliver(0, ByteRange::new(end - 1, archive.len() as u64));
    owner.close(0);
    let member = member_id(&owner, "alpha.bin");
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert!(got.bytes != plain, "opened under the wrong candidate");
    assert!(got.coverage.verified(whole));
    assert!(owner.object.grid.dropped(member, WHOLE));
    assert_eq!(owner.object.grid.fold(member, WHOLE, 0, whole), None);
    let again = |owner: &Owner| {
        owner
            .said
            .iter()
            .filter(|emit| matches!(emit, Emit::Again { .. }))
            .count()
    };
    assert_eq!(again(&owner), 0, "nothing ruled the member");
    assert_eq!(owner.replays, 0);

    owner.refuted(member);
    no_trouble_but_retract(&owner);
    let retracted = |owner: &Owner| {
        owner
            .said
            .iter()
            .filter(|emit| matches!(emit, Emit::Retract(_)))
            .count()
    };
    assert_eq!(retracted(&owner), 1, "read again once: {:?}", owner.said);
    assert_eq!(again(&owner), 1, "{:?}", owner.said);
    assert!(owner.replays > 0);
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert!(got.bytes == plain);
    assert!(got.coverage.verified(whole));
    // Read again in order, it folds into one run the full budget does not
    // count: it cannot be thrown away again.
    assert!(owner.object.grid.fold(member, WHOLE, 0, whole).is_some());
    assert!(owner.posted(0) == Some(archive));
    // The right candidate's fold rules now: a second word changes nothing.
    let (said, replays) = (owner.said.len(), owner.replays);
    owner.refuted(member);
    assert_eq!((owner.said.len(), owner.replays), (said, replays));
}

// The same member under the false candidate alone: the namespace's failed
// check finds no other candidate, so a password is asked for and the
// member's extent is said damaged. The right password offered later gives
// the false one up as a failed fold's doubt is given up: the member is read
// again once, folds, and closes clean, and the store no longer holds it
// damaged. A password given up already, offered again, changes nothing.
#[test]
fn a_member_refuted_with_its_fold_dropped_is_retried_by_a_password_offered_later() {
    use crate::grid::WHOLE;
    let plain = payload(96, 9_000);
    let archive = encrypted(&plain);
    let wrong = false_password(&archive);
    let start = records::local_len(&archive).unwrap() + 12;
    let end = start + plain.len() as u64;
    let whole = ByteRange::new(0, plain.len() as u64);
    let mut owner = Owner::single(Zip::new(), archive.clone());
    owner.pull = Pull::Unseekable;
    for other in 1..=4 {
        for at in 0..4096 {
            owner.object.grid.offer(
                MemberId(other),
                WHOLE,
                &weaver_graph::Segment {
                    range: ByteRange::at(at * 2, 1),
                    crc32: 0,
                    verified: true,
                },
            );
        }
    }
    offer(&mut owner, &wrong);
    owner.deliver(0, ByteRange::new(0, end - 1));
    owner.deliver_as(
        0,
        ByteRange::at(start + 4000, 1),
        Provenance::Repaired,
        None,
    );
    owner.deliver(0, ByteRange::new(end - 1, archive.len() as u64));
    owner.close(0);
    let member = member_id(&owner, "alpha.bin");
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.object.grid.dropped(member, WHOLE));
    assert_eq!(owner.object.grid.fold(member, WHOLE, 0, whole), None);
    let count = |owner: &Owner, of: fn(&Emit) -> bool| owner.said.iter().filter(|e| of(e)).count();
    let damaged = |emit: &Emit| matches!(emit, Emit::Damaged { .. });
    let again = |emit: &Emit| matches!(emit, Emit::Again { .. });
    let retract = |emit: &Emit| matches!(emit, Emit::Retract(_));
    let asked = |emit: &Emit| *emit == Emit::NeedsPassword;
    assert_eq!(count(&owner, damaged), 0, "{:?}", owner.said);

    owner.refuted(member);
    assert_eq!(count(&owner, asked), 1, "{:?}", owner.said);
    assert!(count(&owner, damaged) > 0, "{:?}", owner.said);
    assert_eq!(count(&owner, again), 0, "{:?}", owner.said);
    assert!(owner.object.members[member.0 as usize].damaged);
    let said_damage = count(&owner, damaged);

    offer(&mut owner, PASSWORD);
    assert_eq!(
        count(&owner, retract),
        1,
        "read again once: {:?}",
        owner.said
    );
    assert_eq!(count(&owner, again), 1, "{:?}", owner.said);
    assert_eq!(count(&owner, asked), 1, "{:?}", owner.said);
    assert_eq!(count(&owner, damaged), said_damage, "{:?}", owner.said);
    assert!(owner.replays > 0);
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert!(got.bytes == plain);
    assert!(owner.object.grid.fold(member, WHOLE, 0, whole).is_some());
    // The damage the store said is no longer its own: the member started
    // over, and nothing held it damaged once the store ruled again.
    assert!(!owner.object.members[member.0 as usize].damaged);
    let mut out = Vec::new();
    owner
        .object
        .quiet(&crate::testing::Quiet(Vec::new()), &mut out);
    assert!(out.is_empty(), "{out:?}");
    assert!(owner.posted(0) == Some(archive));

    let (said, replays) = (owner.said.len(), owner.replays);
    offer(&mut owner, &wrong);
    owner.refuted(member);
    assert_eq!((owner.said.len(), owner.replays), (said, replays));
}

fn no_trouble_but_retract(owner: &Owner) {
    for emit in &owner.said {
        assert!(
            !matches!(
                emit,
                Emit::Damaged { .. } | Emit::NeedsEngine(_) | Emit::Refuse(_) | Emit::NeedsPassword
            ),
            "unexpected {emit:?}"
        );
    }
}

// Every file a stored ZipCrypto entry whose local header says its sizes.
fn encrypted_entries(files: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut archive = Vec::new();
    let mut directory = Vec::new();
    for (name, plain) in files {
        let at = archive.len() as u32;
        // From the version needed to the lengths of the name and the extra
        // field, which both records say alike.
        let mut shared = Vec::new();
        for value in [20u16, 1, 0, 0, 0x21] {
            shared.extend(value.to_le_bytes());
        }
        let length = plain.len() as u32;
        for value in [crate::grid::crc32(plain), length + 12, length] {
            shared.extend(value.to_le_bytes());
        }
        shared.extend((name.len() as u16).to_le_bytes());
        shared.extend(0u16.to_le_bytes());
        archive.extend(0x0403_4b50u32.to_le_bytes());
        archive.extend(&shared);
        archive.extend(name.as_bytes());
        archive.extend(super::super::crypto::encrypt_fixture(PASSWORD, plain));
        directory.extend(0x0201_4b50u32.to_le_bytes());
        directory.extend(20u16.to_le_bytes());
        directory.extend(&shared);
        directory.extend([0; 10]);
        directory.extend(at.to_le_bytes());
        directory.extend(name.as_bytes());
    }
    let start = archive.len() as u32;
    archive.extend(&directory);
    archive.extend(0x0605_4b50u32.to_le_bytes());
    archive.extend([0; 4]);
    for _ in 0..2 {
        archive.extend((files.len() as u16).to_le_bytes());
    }
    archive.extend((directory.len() as u32).to_le_bytes());
    archive.extend(start.to_le_bytes());
    archive.extend(0u16.to_le_bytes());
    // The independent library reader checks the fixture.
    let mut reader = ::zip::ZipArchive::new(Cursor::new(&archive)).unwrap();
    let last = files.len() - 1;
    let mut decoded = Vec::new();
    std::io::Read::read_to_end(
        &mut reader.by_index_decrypt(last, PASSWORD.as_bytes()).unwrap(),
        &mut decoded,
    )
    .unwrap();
    assert!(decoded == files[last].1);
    drop(reader);
    archive
}

// The walk an encrypted front starts, with its keys at hand and without: a
// round looks at the keys of the entries it brings something for, and holds
// against what is kept only what the round before it wanted.
#[test]
fn walked_encrypted_entries_in_one_delivery_cost_their_own_bytes() {
    // Enough that the directory starts ahead of the window the end record
    // is looked for in at both sizes, and is wanted on its own.
    const SMALL: usize = 2_000;
    for password in [true, false] {
        let walked = |count: usize| {
            let files = small_files(count);
            let archive = encrypted_entries(&files);
            let length = archive.len() as u64;
            let mut owner = Owner::alone(Zip::new(), archive);
            owner.pull = Pull::Moved(0);
            if password {
                offer(&mut owner, PASSWORD);
            }
            let before = super::super::looked::counts();
            let compared = crate::kept::compared::count();
            owner.arrive(0, ByteRange::new(0, length));
            let compared = crate::kept::compared::count() - compared;
            let looked = super::super::looked::counts().since(before);
            assert!(owner.object.walking);
            assert_eq!(owner.members.len(), count);
            assert_eq!(owner.said.contains(&Emit::NeedsPassword), !password);
            assert!(looked.spanned < 8 * length, "{looked:?} of {length}");
            assert!(compared < 8 * length, "{compared} of {length}");
            assert!(looked.rechecked <= 4 * count as u64, "{looked:?}");
            assert!(looked.opened <= 4 * count as u64, "{looked:?}");
            assert!(looked.searched < 8, "{looked:?}");
            if password {
                owner.close(0);
                no_handoff(&owner);
                assert!(owner.members.values().all(|got| got.closed));
            }
            (looked, compared)
        };
        let (small, large) = (walked(SMALL), walked(2 * SMALL));
        no_faster_than_members(small.0.spanned, large.0.spanned);
        no_faster_than_members(small.0.opened, large.0.opened);
        no_faster_than_members(small.1, large.1);
    }
}

// Walked from the front in one delivery and in many, read from its
// directory, and given its password before its bytes or after them: the
// same members, in the same order, of the same bytes.
#[test]
fn an_encrypted_zip_walked_or_read_from_its_directory_is_the_same() {
    let files = small_files(60);
    let archive = encrypted_entries(&files);
    let wanted: Vec<Ended> = files
        .iter()
        .map(|(name, bytes)| (name.clone(), Some(bytes.len() as u64), bytes.clone(), true))
        .collect();
    for late in [false, true] {
        let read = |mut owner: Owner, pull: Pull, frame: usize| {
            owner.pull = pull;
            if !late {
                offer(&mut owner, PASSWORD);
            }
            owner.whole(frame);
            if late {
                assert!(owner.said.contains(&Emit::NeedsPassword));
                offer(&mut owner, PASSWORD);
            }
            no_handoff(&owner);
            ended(&owner, &archive)
        };
        let single = || Owner::single(Zip::new(), archive.clone());
        assert!(read(single(), Pull::Moved(1), 4096) == wanted, "{late}");
        for frame in [archive.len(), 4096, 101, 37] {
            let alone = Owner::alone(Zip::new(), archive.clone());
            assert!(
                read(alone, Pull::Moved(0), frame) == wanted,
                "{late} {frame}"
            );
        }
    }
}
