// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! RFC numbers and section numbers refer to the published RFC Editor texts.
//! Exercise runs a wire assertion here. Unit and Explicit check references to
//! ordinary and opt-in unit tests respectively. Run those separately for results.
//! Outside explains an inapplicable scenario. ProfileLimit names a deliberate
//! deviation and the test for the narrower behavior.
//! A passing reference check does not establish full RFC conformance.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use weaver_webrtc::{
    budget::Budget,
    dtls::{Dtls, Identity, Role},
    ice::{Ice, SentOffer},
    sctp::{Association, Config, MTU},
    sdp::{Allowed, Description, Setup},
    stun,
};

enum Evidence {
    Exercise(fn()),
    Unit(&'static str),
    ProfileLimit(&'static str, &'static str),
    Explicit(&'static str),
    Outside(&'static str),
}

use Evidence::*;

type Requirement = (&'static str, &'static str, Evidence);

// Read independent wire offsets here, keeping the encoder out of the assertions.
fn fields(mut input: &[u8]) -> BTreeMap<u16, &[u8]> {
    let mut result = BTreeMap::new();
    while !input.is_empty() {
        let kind = u16::from_be_bytes([input[0], input[1]]);
        let len = usize::from(u16::from_be_bytes([input[2], input[3]]));
        // STUN lengths exclude the four-byte header.
        assert!(result.insert(kind, &input[4..4 + len]).is_none());
        input = &input[4 + len.next_multiple_of(4)..];
    }
    result
}

fn endpoints() -> (Allowed, Allowed) {
    let address = |n| Allowed::check(([11, 0, 0, n], 5000).into(), |_| true).unwrap();
    (address(1), address(2))
}

fn peers(now: Instant) -> (Ice, Ice) {
    let (left, right) = endpoints();
    let offer = Description::local([1; 24], [3; 32], None, &[left]);
    let answer = Description::local([2; 24], [4; 32], Some(&offer), &[right]);
    let pool = Arc::new(Budget::default());
    (
        Ice::new(
            SentOffer::new(offer.clone()),
            answer.clone(),
            true,
            [5; 32],
            now,
            pool.clone(),
            |_| true,
        ),
        Ice::new(
            SentOffer::new(answer),
            offer,
            false,
            [6; 32],
            now,
            pool,
            |_| true,
        ),
    )
}

fn binding_format() {
    let now = Instant::now();
    let (mut client, mut server) = peers(now);
    let (from, to) = endpoints();
    let (mut request, mut response) = (Vec::new(), Vec::new());
    assert_eq!(client.check(&mut request, now), Some(to));
    assert_eq!(&request[..2], &[0, 1]);
    assert_eq!(&request[4..8], &0x2112_a442u32.to_be_bytes());
    assert_eq!(
        usize::from(u16::from_be_bytes([request[2], request[3]])),
        request.len() - 20
    );
    let attrs = fields(&request[20..]);
    assert_eq!(attrs[&6], b"0202020202020202:0101010101010101");
    assert_eq!(attrs[&0x24].len(), 4);
    assert_eq!(attrs[&0x802a].len(), 8);
    assert!(!attrs.contains_key(&0x8029));
    assert!(!attrs.contains_key(&0x25));
    assert_eq!(attrs[&8].len(), 20);
    let end = request.len() - 8;
    assert_eq!(&request[end..end + 4], &[0x80, 0x28, 0, 4]);
    assert_eq!(
        &request[end + 4..],
        &((crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, &request[..end]) as u32)
            ^ 0x5354_554e)
            .to_be_bytes()
    );
    assert!(server.receive(&request, from, now, &mut response));
    assert_eq!(&response[..2], &[1, 1]);
    assert_eq!(&response[8..20], &request[8..20]);
    let mapped = fields(&response[20..])[&0x20];
    assert_eq!(&mapped[..2], &[0, 1]);
    assert_eq!(&mapped[2..4], &(5000u16 ^ 0x2112).to_be_bytes());
    assert_eq!(&mapped[4..], &(0x0b00_0001u32 ^ 0x2112_a442).to_be_bytes());
}

fn consent_schedule() {
    let mut now = Instant::now();
    let (mut a, mut b) = peers(now);
    let (from, to) = endpoints();
    let (mut request, mut response) = (Vec::new(), Vec::new());
    for nominate in [false, true] {
        assert_eq!(a.check(&mut request, now), Some(to));
        assert_eq!(fields(&request[20..]).contains_key(&0x25), nominate);
        assert!(b.receive(&request, from, now, &mut response));
        a.receive(&response, to, now, &mut request);
        assert_eq!(a.selected(now), nominate.then_some(to));
        if !nominate {
            now = a.deadline(now).unwrap();
        }
    }
    let mut transactions = BTreeSet::new();
    let mut intervals = BTreeSet::new();
    for _ in 0..16 {
        let due = a.deadline(now).unwrap();
        let interval = due.duration_since(now);
        assert!((Duration::from_secs(4)..=Duration::from_secs(6)).contains(&interval));
        intervals.insert(interval);
        now = due;
        assert_eq!(a.consent(&mut request, now), Some(to));
        assert!(transactions.insert(stun::transaction(&request).unwrap()));
        assert!(b.receive(&request, from, now, &mut response));
        a.receive(&response, to, now, &mut request);
        assert_eq!(a.consent(&mut request, now), None);
    }
    // Fixed input seeds make this deterministic. This checks variation
    // and interval bounds, without claiming a statistical distribution.
    assert!(intervals.len() > 1);
}

fn dtls_first_flight() {
    let now = Instant::now();
    let id = Identity::generate(1_800_000_000).unwrap();
    let mut client = Dtls::new(Role::Client, &id, [2; 32], now, [3; 32]).unwrap();
    let mut record = Vec::new();
    assert!(client.transmit(&mut record).unwrap());
    assert_eq!(&record[..3], &[22, 0xfe, 0xfd]);
    assert_eq!(&record[3..11], &[0; 8]);
    assert_eq!(record[13], 1);
    assert_eq!(&record[17..22], &[0; 5]);
    assert_eq!(&record[14..17], &record[22..25]);
    assert_eq!(&record[25..27], &[0xfe, 0xfd]);
    assert_eq!(&record[27..59], &[3; 32]);
    assert_eq!(&record[59..67], &[0, 0, 0, 2, 0xc0, 0x2b, 1, 0]);
    let first = client.deadline().unwrap();
    assert_eq!(first.duration_since(now), Duration::from_secs(1));
    client.timeout(first).unwrap();
    assert_eq!(
        client.deadline().unwrap().duration_since(first),
        Duration::from_secs(2)
    );
}

fn init_parameters() {
    let now = Instant::now();
    let mut association = Association::new(
        Config {
            offerer: true,
            dtls_client: true,
            local_port: 5000,
            remote_port: 5001,
            max_message_size: 65536,
            entropy: [7; 24],
        },
        now,
    )
    .unwrap();
    let mut buf = [0; MTU];
    let n = association.transmit(&mut buf, now).unwrap();
    assert_eq!(&buf[..8], &[0x13, 0x88, 0x13, 0x89, 0, 0, 0, 0]);
    assert_eq!(buf[12], 1);
    assert_ne!(&buf[16..20], &[0; 4]);
    assert_ne!(&buf[24..26], &[0; 2]);
    assert_ne!(&buf[26..28], &[0; 2]);
    let mut params = &buf[32..n];
    let mut seen = BTreeSet::new();
    while !params.is_empty() {
        let kind = u16::from_be_bytes([params[0], params[1]]);
        let size = usize::from(u16::from_be_bytes([params[2], params[3]]));
        assert!(seen.insert(kind));
        match kind {
            0x8008 => assert_eq!(&params[4..size], &[130, 192]),
            0x8001 => assert_eq!(&params[4..size], &1u32.to_be_bytes()),
            0xc000 => assert_eq!(size, 4),
            5 | 6 | 12 => panic!("address parameter in DTLS-encapsulated INIT"),
            _ => (),
        }
        params = &params[size.next_multiple_of(4)..];
    }
    assert!(seen.is_superset(&BTreeSet::from([0x8008, 0x8001, 0xc000])));
}

fn initial_offer_answer() {
    let offer = Description::local([7; 24], [9; 32], None, &[]);
    assert_eq!(offer.setup, Setup::ActPass);
    let answer = Description::local([8; 24], [10; 32], Some(&offer), &[]);
    assert_eq!(answer.setup, Setup::Active);
    let text = answer.encode();
    assert!(text.contains("m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n"));
    let parsed = Description::parse(&text, true).unwrap();
    assert_eq!(parsed.max_message_size, 262144);
    assert_eq!(parsed.port, 5000);
    assert_eq!(parsed.fingerprint, answer.fingerprint);
    let absent = text.replace("a=max-message-size:262144\r\n", "");
    assert_eq!(
        Description::parse(&absent, true).unwrap().max_message_size,
        65536
    );
    assert!(Description::parse(&text.replace("a=sctp-port:5000\r\n", ""), true).is_err());
    assert!(Description::parse(&text.replace("setup:active", "setup:holdconn"), true).is_err());
}

const SCTP: &[Requirement] = &[
    (
        "9260 §5",
        "Reject late cookie echoes after the setup deadline",
        Unit("setup_expiry_rejects_late_cookie_echo"),
    ),
    (
        "8832 §5.2",
        "Read both the standard and Pion ACK encodings",
        Unit("pion_padded_channel_ack"),
    ),
    (
        "9260 §§3.1, 3.3.2, 8261 §6.1, 8831 §6.1, 9653 §§4–5.1",
        "Inspect INIT ports, tags, streams, address omission and extension declarations",
        Exercise(init_parameters),
    ),
    (
        "9260 §6.2.1",
        "Restore flight accounting when the last gap disappears",
        Unit("withdrawn_last_gap"),
    ),
    (
        "9260 §6.3.2",
        "Back off T3 while the first outstanding TSN remains missing",
        Unit("retransmit_and_backoff"),
    ),
    (
        "9260 §§6.5, 6.9",
        "Keep one stream sequence number through the final fragment",
        Unit("peer_message_limit"),
    ),
    (
        "9260 §7.2.5.2",
        "Retain outstanding DATA without sampling the previous path",
        Unit("path_change_retains_data_without_sampling_the_old_path"),
    ),
    (
        "9260 §9.2",
        "Deliver buffered bytes on clean EOF",
        Unit("clean_eof_drains_bytes_and_releases_the_receive_grant"),
    ),
    (
        "9260 §9.2",
        "Enforce the shutdown guard before sending more data",
        Unit("overdue_shutdown_aborts_before_pending_data"),
    ),
    (
        "6525 §5.1.1",
        "Serialize reset requests for distinct refused channels",
        Unit("overlapping_channel_refusals_are_serialized"),
    ),
    (
        "9260 §5.1.1",
        "Negotiate asymmetric stream counts",
        Unit("asymmetric_stream_counts"),
    ),
    (
        "9260 §§5.1.3–5.1.5",
        "Limit the opaque cookie to the association's setup lifetime",
        Unit("cookie_echo_cannot_beat_a_due_setup_timer"),
    ),
    (
        "9260 §5.2.6",
        "End a stale cookie exchange only in COOKIE-ECHOED",
        Unit("stale_cookie_error_applies_only_while_awaiting_ack"),
    ),
    (
        "9260 §6.10",
        "Validate bundling restrictions for INIT, INIT ACK and SHUTDOWN COMPLETE",
        Unit("singleton_chunk_bundling_rules"),
    ),
    (
        "9260 §8.5.1",
        "Handle reflected verification tags on ABORT and SHUTDOWN COMPLETE",
        Unit("reflected_abort_and_shutdown_complete_tags"),
    ),
    (
        "8261 §§4, 6.2, 8831 §5",
        "Discover a path MTU without depending on ICMP",
        Unit("data_probe_grows_only_the_confirmed_path_and_retries_at_base_size"),
    ),
    (
        "8261 §§4, 6.2",
        "Never count a retransmission at the base size as proof of a larger path",
        Unit("a_path_that_loses_each_probe_keeps_the_base_size"),
    ),
    (
        "9260 §6.4",
        "Fail over among SCTP destinations",
        Outside("ICE selects the single path below the association"),
    ),
    (
        "9653 §5.2",
        "Retain CRC for ASCONF packets",
        Outside("The single-address profile does not send ASCONF"),
    ),
    (
        "9260 §6.3.3",
        "Recover a lost window after one expiry",
        Unit("recovery_whole_window_one_expiry"),
    ),
    (
        "9260 §6.2",
        "Keep SACKs independent of control throttling",
        Unit("recovery_sacks_ignore_control_throttle"),
    ),
    (
        "3758 §3.6",
        "Reject a hole in a reliable message",
        Unit("recovery_forward_cannot_skip_reliable_bytes"),
    ),
    (
        "Plan §5.4",
        "Grow receive credit for a fast reader",
        Unit("fast_reader_grows_receive_grant_to_two_mib"),
    ),
    (
        "9260 §3",
        "Read padded INIT parameters from a Pion packet",
        Unit("pion_init_and_checksum"),
    ),
    (
        "9260 §3",
        "Drop a truncated INIT",
        Unit("pion_init_and_checksum"),
    ),
    (
        "9260 §3.1",
        "Ignore DATA carrying the wrong verification tag",
        Unit("binary_and_text"),
    ),
    (
        "9260 §3.1",
        "Validate ports independently of the checksum",
        Unit("ports_crc_and_empty_data"),
    ),
    (
        "9260 §3.2",
        "Report an unknown chunk with skip-and-report action",
        Unit("controls_and_limits"),
    ),
    (
        "9260 §3.2",
        "Follow the remaining unknown-chunk actions",
        Unit("unknown_chunks_before_data"),
    ),
    (
        "9260 §3.3.1",
        "Require user bytes in every DATA chunk",
        Unit("ports_crc_and_empty_data"),
    ),
    (
        "9260 §3.3.4",
        "Encode relative gap offsets in SACK",
        Unit("retransmit_and_backoff"),
    ),
    (
        "9260 §3.3.4",
        "Validate peer SACK ranges",
        Unit("invalid_sack_ranges_do_not_release_sent_data"),
    ),
    (
        "9260 §§3.3.5–6",
        "Echo HEARTBEAT information unchanged",
        Unit("controls_and_limits"),
    ),
    (
        "9260 §5",
        "Converge on one association when starts cross",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "9260 §5",
        "Retry INIT and COOKIE ECHO without changing identity",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "9260 §5",
        "Require the issued state cookie",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "9260 §5",
        "Repeat COOKIE ACK after loss",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "9260 §5",
        "Restart an association in place",
        Outside("A new connection needs fresh ICE credentials and DTLS state"),
    ),
    (
        "9260 §6",
        "Deliver once across loss, reordering and TSN wrap",
        Unit("loss_and_reordering"),
    ),
    (
        "9260 §6",
        "Suppress duplicate DATA",
        Unit("binary_and_text"),
    ),
    (
        "9260 §6",
        "Preserve a stream through sequence wrap over a 1 GiB echo",
        Explicit("gigabyte_echo"),
    ),
    (
        "Plan §13 phase 3",
        "Echo a GiB byte for byte with every twentieth datagram lost, including ICE and DTLS",
        Explicit("encrypted_gigabyte_echo_with_five_percent_loss"),
    ),
    (
        "9260 §6.2",
        "Hold back data past the advertised window",
        Unit("larger_than_window"),
    ),
    (
        "9260 §6.2",
        "Deliver ordered fragments of a message larger than the window",
        Unit("larger_than_window"),
    ),
    (
        "9260 §6.2",
        "Retain a previously advertised window during grant reduction",
        Unit("tiny_pieces"),
    ),
    (
        "9260 §6.2",
        "Acknowledge an in-order pair or expire the delayed ACK timer",
        Unit("acknowledge_pairs_or_expire_the_delay"),
    ),
    (
        "9260 §6.3",
        "Back off the retransmission timer",
        Unit("retransmit_and_backoff"),
    ),
    (
        "9260 §6.3",
        "Ignore retransmitted samples when estimating RTT",
        Unit("retransmitted_sample_keeps_backed_off_rto"),
    ),
    (
        "9260 §6.8",
        "Validate CRC32C against a wire vector",
        Unit("pion_init_and_checksum"),
    ),
    (
        "9260 §7",
        "Bound the initial send burst",
        Unit("retransmit_and_backoff"),
    ),
    (
        "9260 §7.2.4",
        "Fast retransmit after distinct missing reports",
        Unit("retransmit_and_backoff"),
    ),
    (
        "9260 §7",
        "Resume after a zero-window probe",
        Unit("window_probes_do_not_spend_the_loss_budget"),
    ),
    (
        "9260 §§6.1, 6.2",
        "End the association after unanswered zero-window probes",
        Unit("unanswered_window_probes_end_the_association"),
    ),
    (
        "9260 §3.2.1",
        "Report every unrecognized INIT parameter whose type asks for it",
        Unit("every_reported_init_parameter_is_returned"),
    ),
    (
        "9260 §6.2",
        "Abort an empty DATA chunk with No User Data naming its TSN",
        Unit("ports_crc_and_empty_data"),
    ),
    (
        "9260 §5.1",
        "Echo the peer's cookie whole past a small route limit",
        Unit("a_peer_cookie_is_echoed_past_a_small_route_limit"),
    ),
    (
        "9260 §7",
        "Adjust the congestion window on ACK and loss",
        Unit("congestion_growth_and_recovery_boundaries"),
    ),
    (
        "9260 §8",
        "End the association on exhausted retries",
        Unit("retransmit_and_backoff"),
    ),
    ("9260 §9", "Stop on peer ABORT", Unit("controls_and_limits")),
    (
        "9260 §§3.3.10.12, 9.1",
        "Distinguish a peer application abort without retaining its text",
        Unit("user_abort_is_distinct_from_an_unspecified_peer_abort"),
    ),
    (
        "9260 §9.2",
        "Answer crossing DATA immediately with the updated cumulative TSN",
        Unit("data_crossing_shutdown_gets_an_updated_shutdown_immediately"),
    ),
    (
        "9260 §9.2",
        "Report gaps separately and resend the updated SHUTDOWN on T2 expiry",
        Unit("shutdown_retains_the_gap_report_and_retransmits_the_latest_tsn"),
    ),
    (
        "9260 §9",
        "Drain before closing and bound shutdown",
        Unit("reset_then_shutdown"),
    ),
    (
        "9260 §9",
        "Handle simultaneous shutdown and loss of the final ACK",
        Unit("simultaneous_shutdown_tolerates_one_lost_ack"),
    ),
    (
        "8261 §6.1",
        "Negotiate additional SCTP addresses",
        Outside("One association uses a single ICE-selected DTLS path"),
    ),
    (
        "8261 §3",
        "Carry one SCTP packet per DTLS application record",
        Unit("each_sctp_fragment_occupies_one_application_record"),
    ),
    (
        "9653 §5.2",
        "Retain CRC on INIT and COOKIE ECHO",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "9653 §5",
        "Use zero with DTLS negotiation",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "9653 §5",
        "Keep CRC when the peer omits the offer",
        Unit("pion_init_and_checksum"),
    ),
    (
        "9653 §5.3",
        "Verify every nonzero checksum after negotiation",
        Unit("ports_crc_and_empty_data"),
    ),
    (
        "3758 §3",
        "Accept abandonment on a refused stream only",
        Unit("refused_channels"),
    ),
    (
        "3758 §3",
        "Originate FORWARD TSN",
        Outside("We send reliable ordered messages only"),
    ),
    (
        "6525 §5",
        "Wait for confirmation before outgoing stream reset",
        Unit("reset_then_shutdown"),
    ),
    (
        "6525 §5",
        "Defer an incoming reset until its last TSN arrives",
        Unit("deferred_peer_reset"),
    ),
    (
        "6525 §5",
        "Match reset responses and repeat completed replies",
        Unit("only_a_completed_reset_can_be_replayed"),
    ),
];

const CHANNEL: &[Requirement] = &[
    (
        "8841 §§4–6, 8842 §§5.1–5.3",
        "Emit one data format, require the SCTP port, default the size and select active",
        Exercise(initial_offer_answer),
    ),
    (
        "8841 §9.3",
        "Both peers initiate one association on the negotiated ports",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "8831 §6.1",
        "Support multiple simultaneous streams and partial-reliability policies",
        ProfileLimit(
            "Plan §10.4 refuses additional channels, unordered delivery and partial reliability",
            "only_an_ordered_reliable_open_is_accepted",
        ),
    ),
    (
        "8831 §6.6",
        "Use an empty binary PPID for a zero-length application message",
        Unit("empty_binary_message_spends_one_byte_without_inserting_stream_data"),
    ),
    (
        "8832 §6",
        "Send OPEN with PPID 50",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "8832 §6",
        "Reset a second stream without changing the first",
        Unit("overlapping_channel_refusals_are_serialized"),
    ),
    (
        "8832 §6",
        "Reject an OPEN on an already open stream without sending another ACK",
        Unit("duplicate_open_resets_the_channel_without_ack"),
    ),
    (
        "8832 §5.1",
        "Ignore the reliability parameter of an incoming reliable OPEN",
        Unit("reliable_open_ignores_reliability_parameter"),
    ),
    (
        "8831 §6.5",
        "Negotiate a channel externally",
        Outside("Both endpoints use in-band DCEP"),
    ),
    (
        "8831 §6.2",
        "Reset congestion state when the selected path changes",
        Unit("path_change_retains_data_without_sampling_the_old_path"),
    ),
    (
        "8831 §6.5",
        "Accept only one bidirectional stream",
        Unit("refused_channels"),
    ),
    (
        "8831 §6.6",
        "Carry binary application bytes using PPID 53",
        Unit("binary_and_text"),
    ),
    (
        "8831 §6.6",
        "Consume the single-byte empty binary representation",
        Unit("fragmented_open"),
    ),
    (
        "8831 §6.6",
        "Reject text in the WebTorrent byte stream",
        Unit("binary_and_text"),
    ),
    (
        "8831 §6.6",
        "Preserve application message boundaries on receive",
        ProfileLimit(
            "Plan §5.4 validates boundaries at the channel and streams fragments to BitTorrent immediately",
            "fragment_boundaries_advance_the_stream_sequence_only_on_end",
        ),
    ),
    (
        "8831 §6.6",
        "Keep outgoing messages within 16 KiB",
        Unit("peer_message_limit"),
    ),
    (
        "8831 §6.7",
        "Close the channel with a stream reset",
        Unit("reset_then_shutdown"),
    ),
    (
        "8832 §§4, 6",
        "Choose the opening stream by DTLS parity",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "8832 §6",
        "Refuse a peer opening the wrong parity",
        Unit("fragmented_open"),
    ),
    (
        "8832 §6",
        "Send DCEP OPEN first and answer it with ACK",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "8832 §6",
        "Reject data received before OPEN",
        Unit("channel_requires_open_and_exact_ack"),
    ),
    (
        "8832 §6",
        "Hold ordered Firefox data on the locally opened stream until confirmation",
        Unit("firefox_binary_before_channel_ack_waits_for_confirmation"),
    ),
    (
        "8832 §5.1",
        "Refuse a partially reliable channel",
        Unit("fragmented_open"),
    ),
    ("8832 §6", "Reject unordered DATA", Unit("fragmented_open")),
    (
        "8832 §5.1",
        "Accept a UTF-8 label fragmented across code points",
        Unit("fragmented_open"),
    ),
    (
        "8832 §5.1",
        "Validate label and protocol lengths and UTF-8",
        Unit("channel_requires_open_and_exact_ack"),
    ),
    (
        "8832 §5.2",
        "Validate ACK type and length",
        Unit("channel_requires_open_and_exact_ack"),
    ),
    (
        "8841 §6",
        "Respect the peer message maximum",
        Unit("peer_message_limit"),
    ),
];

const DTLS: &[Requirement] = &[
    (
        "5246 §§7.4.3, 7.4.8",
        "Verify signed handshakes from libdatachannel, Pion, Chromium, Firefox and Linux WebKit",
        Unit("recorded_peer_handshakes_verify_both_signatures"),
    ),
    (
        "5246 §7.4.9, 6347 §4.2.6, 8261 §4",
        "Authenticate both recorded Finished messages and answer each peer's encrypted SCTP INIT",
        Unit("recorded_peer_handshakes_verify_both_signatures"),
    ),
    (
        "6347 §4.2.1",
        "Exclude repeated cookie challenges and superseded ClientHello messages from the transcript",
        Unit("repeated_cookie_challenges_use_only_the_final_client_hello"),
    ),
    (
        "6347 §§4.1, 4.2.2, 4.2.4.1, 8827 §6.5",
        "Start at epoch and sequence zero, advertise DTLS 1.2 with C02B and double the initial timer",
        Exercise(dtls_first_flight),
    ),
    (
        "6347 §4.1.1",
        "Keep a sealed application record within one datagram",
        Unit("application_record_must_fit_the_datagram"),
    ),
    (
        "6347 §4.2.6",
        "Use the cookie-adjusted transcript for certificate and Finished processing",
        Unit("cookie_transcript_and_extended_master_secret"),
    ),
    (
        "6347 §4.2.7",
        "Handle close_notify in a datagram that also completes the handshake",
        Unit("closing_alert_bundled_with_finished_ends_setup"),
    ),
    (
        "6347 §4.2.4",
        "Start retransmission timing on the validated path",
        Unit("slow_ice_does_not_spend_the_first_dtls_retry"),
    ),
    (
        "5246 §§7.4.4, 7.4.5",
        "Require a compatible CertificateRequest followed by an empty ServerHelloDone",
        Unit("certificate_request_and_exchange_framing"),
    ),
    (
        "5246 §7.4.7",
        "Verify the structure and length of the client key exchange",
        Unit("certificate_request_and_exchange_framing"),
    ),
    (
        "6347 §4.2.4",
        "Recover from independent loss in every handshake flight",
        Unit("recover_each_handshake_flight_independently"),
    ),
    (
        "6347 §4.2.8",
        "Start a second association on an occupied tuple",
        Outside("A socket maps each peer tuple to at most one association"),
    ),
    (
        "5246 §7.4.1",
        "Resume an existing session",
        Outside("Each WebTorrent connection uses a fresh full handshake"),
    ),
    (
        "6347 §4.1.2.7",
        "Discard plaintext alerts",
        Unit("negotiation_drops_plaintext_alert"),
    ),
    (
        "6347 §4.1.2.7",
        "Discard unknown plaintext records",
        Unit("negotiation_drops_unknown_plaintext_record"),
    ),
    (
        "6347 §4.2.3",
        "Drop malformed fragments",
        Unit("negotiation_drops_malformed_plaintext_fragment"),
    ),
    (
        "6347 §4.2.3",
        "Protect buffered data on conflicting overlap",
        Unit("negotiation_drops_conflict_without_overwriting_a_partial_message"),
    ),
    (
        "Plan §5.4",
        "Charge dropped packets against the handshake limit",
        Unit("negotiation_drops_charge_the_packet_limit"),
    ),
    (
        "6347 §4",
        "Honor authenticated fatal alerts",
        Unit("negotiation_authenticated_alert_remains_fatal"),
    ),
    (
        "6347 §4.1",
        "Process several records from one datagram",
        Unit("encrypted_records"),
    ),
    (
        "6347 §4.1",
        "Drop an oversized datagram before processing its first record",
        Unit("oversize_datagrams_are_dropped_before_record_processing"),
    ),
    (
        "6347 §4.1",
        "Discard plaintext application records after establishment",
        Unit("encrypted_records"),
    ),
    (
        "6347 §4.1",
        "Deliver authenticated records once despite reordering",
        Unit("encrypted_records"),
    ),
    (
        "6347 §4.1",
        "Enforce record lengths and allowed epochs",
        Unit("encrypted_truncations_and_epochs"),
    ),
    (
        "6347 §4.2.1",
        "Repeat the same ClientHello with the requested cookie",
        Unit("cookie"),
    ),
    (
        "6347 §4.2.1",
        "Issue a server cookie",
        Outside("This endpoint accepts handshakes only on an ICE-validated path"),
    ),
    (
        "6347 §4.2.3",
        "Reassemble reversed and overlapping fragments",
        Unit("fragments"),
    ),
    (
        "6347 §4.2.3",
        "Reject conflicting overlaps and truncated fragment fields",
        Unit("reject_conflicting_overlap_and_malformed_lengths"),
    ),
    (
        "6347 §4.2.3",
        "Bound allocation before accepting a declared length",
        Unit("fragments"),
    ),
    (
        "6347 §4.2.3",
        "Fragment both certificate flights to fit the route MTU",
        Unit("small_mtu_carries_fragmented_certificates_in_both_roles"),
    ),
    (
        "6347 §§4.2.3–4.2.4",
        "Restart a partially sent fragmented flight with fresh record numbers",
        Unit("fragmented_flight_restarts_with_fresh_record_numbers_after_a_partial_send"),
    ),
    (
        "6347 §4.2.4",
        "Retransmit a flight with new record numbers",
        Unit("lost_flight"),
    ),
    (
        "6347 §4.2.4",
        "Resend our flight once per period when the peer repeats the flight it answers",
        Unit("a_repeated_peer_flight_resends_ours_once_per_period"),
    ),
    (
        "6347 §4.1.2.7, 5246 §7.2.2",
        "Send one fatal alert on failure, sealed once our cipher has changed",
        Unit("failures_send_one_sealed_fatal_alert_after_the_cipher_change"),
    ),
    (
        "6347 §4.2.4",
        "Recover loss of the final server flight",
        Unit("lost_flight"),
    ),
    (
        "6347 §4.2",
        "Bound handshake attempts and lifetime",
        Unit("handshake_bounds"),
    ),
    (
        "6347 §4.2.5",
        "Do not accept Finished before ChangeCipherSpec",
        Unit("finished_before_change_cipher_spec_waits_for_retry"),
    ),
    (
        "6347 §4.2",
        "Do not let early application data cancel server Finished",
        Unit("early_application_cannot_cancel_the_server_finished"),
    ),
    (
        "5246 §7.2",
        "Exchange close_notify and reach the closed state",
        Unit("closing"),
    ),
    (
        "5246 §7.2",
        "Handle authenticated fatal alerts",
        Unit("authenticated_fatal_alert_and_renegotiation_are_terminal"),
    ),
    (
        "5246 §7.4.1",
        "Negotiate the DTLS version, cipher and null compression",
        Unit("negotiation"),
    ),
    (
        "5246 §7.4.1",
        "Reject duplicate extensions and unoffered server selections",
        Unit("duplicate_and_unoffered_extensions"),
    ),
    (
        "5246 §7.4.2",
        "Require a certificate from both sides",
        Unit("neither_role_accepts_an_empty_certificate_chain"),
    ),
    (
        "5246 §7.4.3",
        "Verify the signed ECDHE parameters",
        Unit("signing_proof"),
    ),
    (
        "5246 §7.4.8",
        "Verify client possession of its certificate key",
        Unit("signing_proof"),
    ),
    (
        "5246 §7.4.9",
        "Reject incorrect verify_data even with a valid record tag",
        Unit("wrong_finished_cannot_open_channel"),
    ),
    (
        "5246 §7.4.9",
        "Validate the transcript after a cookie challenge",
        Unit("cookie_transcript_and_extended_master_secret"),
    ),
    (
        "5764 §4",
        "Select an offered SRTP profile",
        Unit("negotiation"),
    ),
    (
        "5764 §4",
        "Reject an unoffered SRTP selection",
        Unit("negotiation"),
    ),
    (
        "5764 §4",
        "Export SRTP media keys",
        Outside("No RTP or RTCP is transported"),
    ),
    (
        "7627 §5",
        "Require the extended master secret in both roles",
        Unit("missing_ems"),
    ),
    (
        "7627 §5",
        "Hash the transcript through ClientKeyExchange for EMS",
        Unit("cookie_transcript_and_extended_master_secret"),
    ),
    (
        "8422 §5",
        "Refuse an unsupported elliptic curve",
        Unit("negotiation"),
    ),
    (
        "8422 §5",
        "Reject malformed public points",
        Unit("both_roles_reject_compressed_and_off_curve_points"),
    ),
    (
        "8827 §6",
        "Match the certificate leaf against the SDP fingerprint",
        Unit("pinned_leaf"),
    ),
    (
        "8827 §6",
        "Refuse renegotiation",
        Unit("authenticated_fatal_alert_and_renegotiation_are_terminal"),
    ),
    (
        "8827 §6",
        "Authenticate before releasing application data",
        Unit("wrong_finished_cannot_open_channel"),
    ),
    (
        "WebRTC identity",
        "Generate a self-signed certificate with a bounded validity and rotation interval",
        Unit("certificate_validity_rotation_and_self_signature"),
    ),
];

const RECORD: &[Requirement] = &[
    (
        "5288 §3",
        "Match an independent key expansion, nonce, AAD and tag",
        Unit("independent_record_vector"),
    ),
    (
        "5288 §3",
        "Match a published AES-GCM tag",
        Unit("nist_gcm_empty_plaintext"),
    ),
    (
        "6347 §4.1.2.6",
        "Commit a replay-window update only after authentication",
        Unit("bad_tag_does_not_advance_replay_window"),
    ),
    (
        "6347 §4.1.2.6",
        "Drop a record outside the replay window",
        Unit("exact_replay_boundary"),
    ),
    (
        "WebRTC key lifetime",
        "Stop at the encryption and authentication-failure limits",
        Unit("limits_are_terminal_and_never_wrap"),
    ),
    (
        "WebRTC key lifetime",
        "Accept the last authenticated record once and stop at the receive limit",
        Unit("last_received_record_is_accepted_once_before_the_hard_limit"),
    ),
];

// The private unit-test modules cannot be imported from an integration test.
// Index synchronous and runtime tests, keeping ignored tests separate.
fn test_names(source: &str) -> BTreeMap<&str, bool> {
    let mut names = BTreeMap::new();
    let mut ignored = None;
    for line in source.lines().map(str::trim) {
        if line == "#[test]" || line.starts_with("#[tokio::test") {
            ignored = Some(false);
        } else if line.starts_with("#[ignore") && ignored.is_some() {
            ignored = Some(true);
        } else if !line.is_empty()
            && !line.starts_with("#[")
            && let Some(explicit) = ignored.take()
            && let Some((name, _)) = line
                .trim_start_matches("async ")
                .strip_prefix("fn ")
                .and_then(|s| s.split_once('('))
        {
            names.insert(name, explicit);
        }
    }
    names
}

fn check(rows: &[Requirement], source: &str) {
    let tests = test_names(source);
    for &(reference, rule, ref evidence) in rows {
        match evidence {
            Exercise(run) => run(),
            Unit(name) | Explicit(name) => {
                let expected = matches!(evidence, Explicit(_));
                assert_eq!(
                    tests.get(name).copied(),
                    Some(expected),
                    "{reference} {rule} cites missing or incorrectly classified test {name}"
                );
            }
            ProfileLimit(reason, name) => {
                assert!(!reason.trim().is_empty());
                assert_eq!(
                    tests.get(name),
                    Some(&false),
                    "{reference} {rule} needs {name}"
                );
            }
            Outside(reason) => {
                assert!(
                    !reason.trim().is_empty(),
                    "{reference} {rule} has no explanation"
                );
            }
        }
    }
}

#[test]
fn ice_and_consent_references() {
    check(
        &[
            (
                "8489 §§5, 6.3.1.1, 14.2, 14.5, 14.7 and 8445 §§7.1, 7.2.2",
                "Inspect Binding lengths, credentials, role, priority, fingerprint and response transaction",
                Exercise(binding_format),
            ),
            (
                "8445 §8.1.1 and 7675 §5.1",
                "Nominate after success and use fresh transactions at varying four-to-six second intervals",
                Exercise(consent_schedule),
            ),
            (
                "8489 §6.3.1",
                "Return an error for an unknown mandatory attribute",
                Unit("unknown_mandatory_attributes_get_a_signed_420"),
            ),
            (
                "8489 §9.1.4",
                "Reject a success response authenticated with the wrong key",
                Unit("consent_revocation_requires_authenticated_matching_response"),
            ),
            (
                "8489 §9.2",
                "Use the long-term credential mechanism",
                Outside("The ICE Binding exchange uses short-term credentials"),
            ),
            (
                "8489 §6.2.2",
                "Frame STUN messages on a byte stream",
                Outside("The transport accepts UDP datagrams only"),
            ),
            (
                "8445 §5.1.3",
                "Retain distinct usable remote candidates",
                Unit("only_distinct_public_addresses_spend_candidate_slots"),
            ),
            (
                "8842 §§5.2–5.4",
                "Accept a passive answer but reject actpass in an answer",
                Unit("offer_and_passive_answer"),
            ),
            (
                "8122 §5, 8842 §5.1",
                "Pin the sha-256 fingerprint among several, at session or media level",
                Unit("the_sha_256_fingerprint_is_the_pin_among_several"),
            ),
            (
                "8445 §16.1",
                "Draw the tie-breaker apart from the check key",
                Unit("the_tie_breaker_is_not_the_check_key"),
            ),
            (
                "Plan §5.4",
                "Bound each connection's share of the session request window",
                Unit("one_connection_cannot_spend_the_session_request_window"),
            ),
            (
                "8445 §§5.1.1.2, 7.2.1",
                "Maintain relay allocations and permissions",
                Outside("The local agent does not gather TURN candidates"),
            ),
            (
                "8445 §6.1.2.3",
                "Calculate full local and remote pair priorities",
                Unit("pair_priority_changes_with_the_controlling_role"),
            ),
            (
                "8445 §7.3.1.4",
                "Accept an authenticated reply to a check superseded by a triggered check",
                Unit("crossed_checks_keep_the_original_signed_success"),
            ),
            (
                "8445 §7.3.1.4",
                "Preserve the expiry of the original transaction",
                Unit("superseded_check_expires_from_its_own_send_time"),
            ),
            (
                "8445 §8.1.1",
                "Nominate the highest-priority valid pair after triggered checks",
                Unit("triggered_check_runs_first_but_higher_priority_pair_wins_nomination"),
            ),
            (
                "8445 §7.3.2",
                "Act as an ICE-lite agent",
                Outside("Both roles initiate their own connectivity checks"),
            ),
            (
                "8445 §9",
                "Restart ICE and replace credentials on the existing connection",
                Outside("The driver creates a new peer connection for a new exchange"),
            ),
            (
                "7675 §5.2",
                "Revoke consent immediately on an authenticated 403",
                Unit("consent_revocation_requires_authenticated_matching_response"),
            ),
            (
                "7675 §6",
                "Hand consent refreshes and channel data to the same path without class overrides",
                Unit("consent_and_channel_data_share_the_selected_transmit_path"),
            ),
            (
                "7675 §6",
                "Use one datagram socket and its default Diffserv class for STUN and DTLS",
                Unit("peer_reflexive_offer_behind_nat_skips_the_blocked_first_candidate"),
            ),
            (
                "7675 §6",
                "Observe the default Diffserv class on ICE, DTLS and encrypted application datagrams at the receiver",
                Explicit("kernel_reports_one_default_class_for_ice_handshake_and_data"),
            ),
            (
                "Plan 191 §9",
                "An idle open channel schedules consent without an SCTP heartbeat",
                Unit("idle_channel_wakes_only_for_consent"),
            ),
        ],
        concat!(
            include_str!("../src/sdp.rs"),
            "\n",
            include_str!("../src/ice/tests.rs"),
            "\n",
            include_str!("../src/connection/tests.rs"),
            "\n",
            include_str!("../../weaver-torrent/src/rtc/interop.rs"),
            "\n",
            include_str!("../../weaver-torrent/src/rtc/interop/routed/traffic.rs")
        ),
    );
    check(
        &[
            (
                "5769 §2.1",
                "Verify short-term integrity and fingerprint",
                Unit("rfc5769_request"),
            ),
            (
                "5769 §2.2",
                "Verify IPv4 response integrity, mapping and fingerprint",
                Unit("rfc5769_ipv4_response"),
            ),
            (
                "5769 §2.3",
                "Verify IPv6 response integrity, mapping and fingerprint",
                Unit("rfc5769_ipv6_response"),
            ),
            (
                "5769 §2.4",
                "Check the long-term vector independently of ICE",
                Unit("rfc5769_long_term_request_is_not_an_ice_check"),
            ),
            (
                "8489 §14.2",
                "Decode IPv4 and IPv6 XOR-MAPPED-ADDRESS",
                Unit("mapped_ipv4_and_ipv6"),
            ),
        ],
        include_str!("../src/stun.rs"),
    );
    check(
        &[
            (
                "8445 §7.3.1.4",
                "Pace a triggered check before ordinary retries",
                Unit("inbound_check_preempts_backoff_but_respects_pacing"),
            ),
            (
                "8445 §§7.2.5.1, 7.3.1.1",
                "Resolve crossed roles with a signed 487",
                Unit("conflicting_roles_use_signed_487_and_switch_the_losing_peer"),
            ),
            (
                "8445 §7.3.1.1",
                "Yield the role to the winning peer",
                Unit("inbound_conflict_switches_role_when_the_peer_wins"),
            ),
            (
                "Plan 191",
                "Renew consent with a peer requiring priority and role",
                Unit("consent_keeps_a_role_requiring_peer_open_for_over_a_minute"),
            ),
            (
                "8445 §7.2.5.2.1",
                "Disregard a successful response from a different address",
                Unit("incoming_checks_cannot_refresh_consent"),
            ),
            (
                "8445 §7.3.1.3",
                "Learn a peer-reflexive address from an authenticated inbound check",
                Unit("full_checklist_allows_rebinding_only_after_a_fresh_check"),
            ),
            (
                "8445 §7.3.1.5",
                "Delay selection of a peer-nominated address until our check succeeds",
                Unit("full_checklist_allows_rebinding_only_after_a_fresh_check"),
            ),
            (
                "7675 §5.1",
                "Answer role-free Binding requests without extending our consent",
                Unit("incoming_checks_cannot_refresh_consent"),
            ),
            (
                "8445 §7",
                "Authenticate early checks without treating them as consent",
                Unit("early_check_requires_matching_credentials_and_does_not_grant_consent"),
            ),
            (
                "8445 §8",
                "Nominate one pair with a stable transaction",
                Unit("late_success_does_not_change_an_in_flight_nomination"),
            ),
            (
                "8445 §14",
                "Pace new checks and bound retries",
                Unit("new_pairs_precede_retries_and_unanswered_checks_stop"),
            ),
            (
                "7675 §5",
                "Only a successful reply refreshes consent",
                Unit("incoming_checks_cannot_refresh_consent"),
            ),
            (
                "7675 §5",
                "Expire unanswered consent transactions independently",
                Unit("expired_consent_transaction_cannot_extend_a_later_grant"),
            ),
            (
                "8445 §7",
                "Require fresh consent when rebinding with a full checklist",
                Unit("full_checklist_allows_rebinding_only_after_a_fresh_check"),
            ),
        ],
        include_str!("../src/ice/tests.rs"),
    );
    check(
        &[(
            "8445 §14",
            "Share check pacing across sessions",
            Unit("eight_sessions_share_one_clock_and_one_pool"),
        )],
        include_str!("../src/budget.rs"),
    );
    check(
        &[
            (
                "8445 §12.2",
                "Ignore an application datagram from an unverified source",
                Unit("unverified_sender_cannot_consume_record"),
            ),
            (
                "7675 §5.2",
                "Process authenticated DTLS closure during setup",
                Unit("closing_alert_bundled_with_finished_ends_setup"),
            ),
            (
                "7675 §5.1",
                "Stop transmitting on expiry",
                Unit("consent_expiry_stops_every_transmission"),
            ),
            (
                "7675 §5",
                "Require consent on a new path",
                Unit("migration_requires_consent_and_preserves_the_admitted_ip"),
            ),
            (
                "8842 §§5.2–5.4",
                "Negotiate both DTLS roles",
                Unit("encrypted_channel_in_both_dtls_roles_and_orderly_shutdown"),
            ),
            (
                "WebRTC key lifetime",
                "Drain the current message and close before the DTLS record limit",
                Unit("dtls_rotation_drains_the_current_message_and_closes_orderly"),
            ),
            (
                "8445 §5",
                "Carry encrypted data over selected IPv6 candidates",
                Unit("ipv6_candidates_keep_consent_and_carry_encrypted_data"),
            ),
            (
                "Plan §12.3",
                "Survive end-to-end packet loss, reordering and duplication",
                Unit("connection_recovers_from_loss_reordering_and_duplication"),
            ),
        ],
        include_str!("../src/connection/tests.rs"),
    );
}

#[test]
fn sctp_and_channel_references() {
    let source = concat!(
        include_str!("../src/sctp/tests.rs"),
        "\n",
        include_str!("../src/sctp/send.rs"),
        "\n",
        include_str!("../src/connection/tests.rs")
    );
    check(SCTP, source);
    check(CHANNEL, source);
}

#[test]
fn dtls_references() {
    check(
        DTLS,
        concat!(
            include_str!("../src/dtls/tests.rs"),
            "\n",
            include_str!("../src/dtls/handshake/tests.rs"),
            "\n",
            include_str!("../src/connection/tests.rs")
        ),
    );
    check(RECORD, include_str!("../src/dtls/record.rs"));
}
