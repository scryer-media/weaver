// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Evidence for the WebTorrent subset. Each row names one behavior checked by
//! a unit test or the reason a facility is out of scope.
//! These integration tests catch stale references and changes to ignored status.
//! They do not run the referenced tests or certify complete RFC conformance.
//! Independent peer trials and a complete audit of normative clauses are pending.

use std::collections::BTreeMap;

enum Evidence {
    Unit(&'static str),
    Explicit(&'static str),
    Outside(&'static str),
}

use Evidence::*;

type Requirement = (&'static str, &'static str, Evidence);

const SCTP: &[Requirement] = &[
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
        "9260 §7",
        "Fast retransmit after distinct missing reports",
        Unit("retransmit_and_backoff"),
    ),
    (
        "9260 §7",
        "Resume after a zero-window probe",
        Unit("window_probes_do_not_spend_the_loss_budget"),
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
        "8261 §3",
        "Negotiate additional SCTP addresses",
        Outside("One association uses a single ICE-selected DTLS path"),
    ),
    (
        "8261 §5",
        "Carry one SCTP packet per DTLS application record",
        Unit("each_sctp_fragment_occupies_one_application_record"),
    ),
    (
        "9653 §5",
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
        "9653 §5",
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
        "Send empty user messages",
        Outside("Zero-length byte-stream writes have no message semantics"),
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
        "8832 §5",
        "Choose the opening stream by DTLS parity",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "8832 §5",
        "Refuse a peer opening the wrong parity",
        Unit("fragmented_open"),
    ),
    (
        "8832 §5",
        "Send DCEP OPEN first and answer it with ACK",
        Unit("crossed_starts_and_cookies"),
    ),
    (
        "8832 §5",
        "Reject data received before OPEN",
        Unit("channel_requires_open_and_exact_ack"),
    ),
    (
        "8832 §5",
        "Refuse a partially reliable channel",
        Unit("fragmented_open"),
    ),
    ("8832 §5", "Reject unordered DATA", Unit("fragmented_open")),
    (
        "8832 §6",
        "Accept a UTF-8 label fragmented across code points",
        Unit("fragmented_open"),
    ),
    (
        "8832 §6",
        "Validate label and protocol lengths and UTF-8",
        Unit("channel_requires_open_and_exact_ack"),
    ),
    (
        "8832 §6",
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
        "6347 §4.2.2",
        "Reassemble reversed and overlapping fragments",
        Unit("fragments"),
    ),
    (
        "6347 §4.2.2",
        "Reject conflicting overlaps and truncated fragment fields",
        Unit("reject_conflicting_overlap_and_malformed_lengths"),
    ),
    (
        "6347 §4.2.2",
        "Bound allocation before accepting a declared length",
        Unit("fragments"),
    ),
    (
        "6347 §4.2",
        "Retransmit a flight with new record numbers",
        Unit("lost_flight"),
    ),
    (
        "6347 §4.2",
        "Recover loss of the final server flight",
        Unit("lost_flight"),
    ),
    (
        "6347 §4.2",
        "Bound handshake attempts and lifetime",
        Unit("handshake_bounds"),
    ),
    (
        "6347 §4.2",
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
];

// The private unit-test modules cannot be imported from an integration test.
// Index only functions annotated with #[test], keeping ignored tests separate.
fn test_names(source: &str) -> BTreeMap<&str, bool> {
    let mut names = BTreeMap::new();
    let mut ignored = None;
    for line in source.lines().map(str::trim) {
        if line == "#[test]" {
            ignored = Some(false);
        } else if line.starts_with("#[ignore") && ignored.is_some() {
            ignored = Some(true);
        } else if !line.is_empty()
            && !line.starts_with("#[")
            && let Some(explicit) = ignored.take()
            && let Some((name, _)) = line.strip_prefix("fn ").and_then(|s| s.split_once('('))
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
            Unit(name) | Explicit(name) => {
                let expected = matches!(evidence, Explicit(_));
                assert_eq!(
                    tests.get(name).copied(),
                    Some(expected),
                    "{reference} {rule} cites missing or incorrectly classified test {name}"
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
                "5769 §2.1",
                "Verify short-term integrity and fingerprint",
                Unit("rfc5769_request"),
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
                "8445 §7.3.1.1",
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
                "7675 §5",
                "Stop transmitting on expiry",
                Unit("consent_expiry_stops_every_transmission"),
            ),
            (
                "7675 §5",
                "Require consent on a new path",
                Unit("migration_requires_consent_and_preserves_the_admitted_ip"),
            ),
            (
                "8841 §6",
                "Negotiate both DTLS roles",
                Unit("encrypted_channel_in_both_dtls_roles_and_orderly_shutdown"),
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
            include_str!("../src/dtls/handshake/tests.rs")
        ),
    );
    check(RECORD, include_str!("../src/dtls/record.rs"));
}
