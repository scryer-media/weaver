// SPDX-License-Identifier: GPL-3.0-or-later
//! Tracker identifiers are Latin-1 code points in JSON.
use super::*;
use serde_derive::{Deserialize, Serialize};

fn binary(id: &[u8; 20]) -> String {
    id.iter().copied().map(char::from).collect()
}
fn id(s: &str) -> Option<Id20> {
    let mut bytes = [0; 20];
    let mut chars = s.chars();
    for b in &mut bytes {
        *b = u8::try_from(chars.next()? as u32).ok()?
    }
    chars
        .next()
        .is_none()
        .then_some(crate::core::hash_id::Id(bytes))
}
// What every message a tracker is sent does.
#[derive(Serialize)]
enum Action {
    #[serde(rename = "announce")]
    Announce,
}
// What a tracker's message says it does.
#[derive(Deserialize, PartialEq)]
#[serde(from = "String")]
enum ToldAction {
    Announce,
    Other,
}
impl From<String> for ToldAction {
    fn from(word: String) -> Self {
        match word.as_str() {
            "announce" => Self::Announce,
            _ => Self::Other,
        }
    }
}
// Which side of a connection a session description is.
#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
enum SignalKind {
    Offer,
    Answer,
}
// Which side a tracker's message says one is.
#[derive(Deserialize, PartialEq)]
#[serde(from = "String")]
enum ToldSignal {
    Offer,
    Answer,
    Other,
}
impl From<String> for ToldSignal {
    fn from(word: String) -> Self {
        match word.as_str() {
            "offer" => Self::Offer,
            "answer" => Self::Answer,
            _ => Self::Other,
        }
    }
}
// What an announce says happened to the torrent.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
enum Event {
    Started,
    Completed,
    Stopped,
}
#[derive(Serialize)]
struct Offer {
    offer_id: String,
    offer: Signal,
}
#[derive(Serialize)]
struct Signal {
    #[serde(rename = "type")]
    kind: SignalKind,
    sdp: String,
}
#[derive(Deserialize)]
struct Received {
    #[serde(rename = "type")]
    kind: ToldSignal,
    sdp: String,
}
#[derive(Serialize)]
struct Answer {
    action: Action,
    info_hash: String,
    peer_id: String,
    to_peer_id: String,
    offer_id: String,
    left: u64,
    answer: Signal,
}

pub(super) fn answer(hash: Id20, ours: Id20, reply: &OutgoingAnswer, left: u64) -> Option<String> {
    let text = weaver_json::to_string(&Answer {
        action: Action::Announce,
        info_hash: binary(&hash.0),
        peer_id: binary(&ours.0),
        to_peer_id: binary(&reply.to.0),
        offer_id: binary(&reply.offer_id.0),
        left,
        answer: Signal {
            kind: SignalKind::Answer,
            sdp: reply.description.encode().to_string(),
        },
    })
    .ok()?;
    (text.len() <= OUTGOING).then_some(text)
}

#[derive(Serialize)]
struct Announce<'a> {
    action: Action,
    info_hash: String,
    uploaded: u64,
    downloaded: u64,
    left: u64,
    numwant: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    event: Option<Event>,
    peer_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    offers: Option<&'a [Offer]>,
}
pub(super) fn encode(
    ask: &Request,
    offers: &[crate::webtorrent::LocalOffer],
) -> anyhow::Result<(String, usize)> {
    let event = match ask.event {
        Some(TrackerRequestEvent::Started) => Some(Event::Started),
        Some(TrackerRequestEvent::Completed) => Some(Event::Completed),
        Some(TrackerRequestEvent::Stopped) => Some(Event::Stopped),
        Some(TrackerRequestEvent::Paused) | None => None,
    };
    let mut encoded = Vec::with_capacity(offers.len());
    for offer in offers {
        encoded.push(Offer {
            offer: Signal {
                sdp: offer.description.encode().to_string(),
                kind: SignalKind::Offer,
            },
            offer_id: binary(&offer.id.0),
        });
    }
    for count in (0..=encoded.len()).rev() {
        let data = Announce {
            action: Action::Announce,
            info_hash: binary(&ask.hash.0),
            uploaded: ask.stats.uploaded_bytes,
            downloaded: ask.stats.downloaded_bytes,
            left: ask.stats.announced_left(),
            numwant: count,
            event,
            peer_id: binary(&ask.peer.0),
            offers: (count != 0).then_some(&encoded[..count]),
        };
        let text = weaver_json::to_string(&data)?;
        if text.len() <= OUTGOING {
            return Ok((text, count));
        }
    }
    anyhow::bail!(super::AnnounceEnd::TooLarge)
}

fn present<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}
#[derive(Deserialize)]
struct Envelope {
    #[serde(default, deserialize_with = "present")]
    action: Option<ToldAction>,
    info_hash: Option<String>,
    interval: Option<u32>,
    #[serde(rename = "min interval")]
    minimum: Option<u32>,
    complete: Option<u32>,
    incomplete: Option<u32>,
    #[serde(rename = "failure reason", default, deserialize_with = "present")]
    failure: Option<String>,
    #[serde(rename = "warning message", default, deserialize_with = "present")]
    warning: Option<String>,
    #[serde(default, deserialize_with = "present")]
    peer_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    offer_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    offer: Option<Received>,
    #[serde(default, deserialize_with = "present")]
    answer: Option<Received>,
}
pub(super) enum Incoming {
    Reply(Id20, Result<Reply, Refused>),
    Signal {
        hash: Id20,
        peer: Id20,
        offer_id: Id20,
        answer: bool,
        sdp: String,
    },
    Unassigned,
}

// What a tracker's refusal is about. A refusal may echo an account or a bare
// passkey, so only these fixed labels reach tracker status, logs and
// read-only callers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(in crate::tracker::tracker_comms) enum Refusal {
    #[error("Tracker authorization failed")]
    Authorization,
    #[error("Torrent not registered")]
    NotRegistered,
    #[error("Tracker rate limit reached")]
    RateLimited,
    #[error("Tracker rejected announce")]
    Rejected,
}

// Reads the tracker's words once: a WebSocket tracker gives no code.
fn refusal_of(mut reason: String) -> Refusal {
    reason.truncate(reason.floor_char_boundary(1024));
    reason.make_ascii_lowercase();
    let mentions = |terms: &[&str]| terms.iter().any(|term| reason.contains(term));
    if mentions(&["passkey", "auth", "login", "credential"]) {
        Refusal::Authorization
    } else if mentions(&[
        "unregistered",
        "not registered",
        "torrent not found",
        "unknown torrent",
    ]) {
        Refusal::NotRegistered
    } else if mentions(&["too many", "rate limit", "slow down", "interval"]) {
        Refusal::RateLimited
    } else {
        Refusal::Rejected
    }
}

pub(super) fn decode(text: &str) -> Option<Incoming> {
    if text.len() > INCOMING {
        return None;
    }
    let e: Envelope = weaver_json::from_str(text).ok()?;
    if e.action != Some(ToldAction::Announce) && (e.action.is_some() || e.failure.is_none()) {
        return None;
    }
    if e.failure.is_some()
        && (e.offer.is_some() || e.answer.is_some() || e.offer_id.is_some() || e.peer_id.is_some())
    {
        return None;
    }
    let Some(hash) = e.info_hash else {
        return e.failure.map(|_| Incoming::Unassigned);
    };
    let hash = id(&hash)?;
    let (signal, answer) = match (e.offer, e.answer) {
        (Some(o), None) if o.kind == ToldSignal::Offer => (o, false),
        (None, Some(a)) if a.kind == ToldSignal::Answer => (a, true),
        (None, None) if e.offer_id.is_none() && e.peer_id.is_none() => {
            if let Some(reason) = e.failure {
                let wait = e
                    .interval
                    .unwrap_or_default()
                    .max(e.minimum.unwrap_or_default());
                let retry =
                    Duration::from_secs(wait.into()).clamp(FLOOR, tracker_comms_http::MAX_INTERVAL);
                return Some(Incoming::Reply(
                    hash,
                    Err(Refused {
                        reason: RefusedReason::Socket(refusal_of(reason)),
                        retry_interval: retry,
                    }),
                ));
            }
            return Some(Incoming::Reply(
                hash,
                Ok(Reply {
                    interval: e.interval?,
                    minimum: e.minimum.unwrap_or(0),
                    seeders: e.complete,
                    leechers: e.incomplete,
                    warning: e.warning,
                }),
            ));
        }
        _ => return None,
    };
    if signal.sdp.len() > 65536 || e.failure.is_some() {
        return None;
    }
    Some(Incoming::Signal {
        hash,
        peer: id(&e.peer_id?)?,
        offer_id: id(&e.offer_id?)?,
        answer,
        sdp: signal.sdp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // A reply's `warning message` is kept, as an HTTP tracker's is; a reply
    // without one has none.
    #[test]
    fn a_reply_keeps_the_trackers_warning_message() {
        let hash = binary(&[7; 20]);
        let warned = weaver_json::json!({
            "action": "announce", "info_hash": hash, "interval": 120,
            "warning message": "slow down"
        });
        let Some(Incoming::Reply(_, Ok(reply))) = decode(&warned.to_string()) else {
            panic!("expected an announce acknowledgement");
        };
        assert_eq!(reply.warning.as_deref(), Some("slow down"));
        let plain = weaver_json::json!({"action": "announce", "info_hash": hash, "interval": 120});
        let Some(Incoming::Reply(_, Ok(reply))) = decode(&plain.to_string()) else {
            panic!("expected an announce acknowledgement");
        };
        assert_eq!(reply.warning, None);
    }

    // A message of an action or a description kind this version does not know
    // is passed over.
    #[test]
    fn a_message_of_an_unknown_action_or_kind_is_passed_over() {
        let hash = binary(&[7; 20]);
        let message = |action: &str, kind: &str| {
            weaver_json::json!({
                "action": action, "info_hash": hash, "peer_id": hash, "offer_id": hash,
                "offer": {"type": kind, "sdp": "v=0"}
            })
            .to_string()
        };
        assert!(matches!(
            decode(&message("announce", "offer")),
            Some(Incoming::Signal { answer: false, .. })
        ));
        for (action, kind) in [
            ("scrape", "offer"),
            ("Announce", "offer"),
            ("announce", "answer"),
            ("announce", "pranswer"),
        ] {
            assert!(decode(&message(action, kind)).is_none(), "{action} {kind}");
        }
    }

    // A refusal is read once into what it is about, and says only that.
    #[test]
    fn a_refusal_reads_as_what_it_is_about() {
        for (said, about, words) in [
            (
                "Invalid passkey s3cret",
                Refusal::Authorization,
                "Tracker authorization failed",
            ),
            (
                "unregistered torrent",
                Refusal::NotRegistered,
                "Torrent not registered",
            ),
            (
                "slow down",
                Refusal::RateLimited,
                "Tracker rate limit reached",
            ),
            ("no", Refusal::Rejected, "Tracker rejected announce"),
        ] {
            let refusal = refusal_of(said.to_owned());
            assert_eq!(refusal, about);
            assert_eq!(refusal.to_string(), words);
        }
    }

    #[test]
    fn generated_tracker_replies_preserve_optional_counts_and_intervals() {
        let hash = std::array::from_fn(|i| u8::try_from(i * 13).unwrap());
        let values = [None, Some(0), Some(1), Some(u32::MAX)];
        for interval in [0, 60, 300, u32::MAX] {
            for minimum in values {
                for seeders in values {
                    for leechers in values {
                        let mut msg = weaver_json::json!({
                            "action": "announce", "info_hash": binary(&hash), "interval": interval
                        });
                        for (name, value) in [
                            ("min interval", minimum),
                            ("complete", seeders),
                            ("incomplete", leechers),
                        ] {
                            if let Some(n) = value {
                                msg.as_object_mut().unwrap().insert(name, n);
                            }
                        }
                        let Some(Incoming::Reply(id, Ok(reply))) = decode(&msg.to_string()) else {
                            panic!("expected an announce acknowledgement");
                        };
                        assert_eq!(id.0, hash);
                        assert_eq!(reply.interval, interval);
                        assert_eq!(reply.minimum, minimum.unwrap_or(0));
                        assert_eq!(reply.seeders, seeders);
                        assert_eq!(reply.leechers, leechers);
                    }
                }
            }
        }
    }

    #[test]
    fn tracker_and_endpoint_agree_on_the_sdp_byte_limit() {
        use weaver_webrtc::sdp::Description;

        let offer = Description::local([1; 24], [2; 32], None, &[]);
        let answer = Description::local([3; 24], [4; 32], Some(&offer), &[]);
        for (kind, description) in [("offer", offer), ("answer", answer)] {
            let mut text = description.encode();
            text.push_str("a=x-label:é");
            let padding = 65536 - text.len() - 2;
            text.extend(std::iter::repeat_n('x', padding));
            text.push_str("\r\n");
            let message = |sdp: &str| {
                weaver_json::json!({
                    "action": "announce",
                    "info_hash": binary(&[1; 20]),
                    "offer_id": binary(&[2; 20]),
                    "peer_id": binary(&[3; 20]),
                    (kind): { "type": kind, "sdp": sdp }
                })
                .to_string()
            };
            let Some(Incoming::Signal { answer, sdp, .. }) = decode(&message(&text)) else {
                panic!("lost {kind} at the SDP limit")
            };
            assert_eq!(answer, kind == "answer");
            assert_eq!(sdp.len(), 65536);
            let parsed = Description::parse(&sdp, answer).unwrap();
            assert_eq!(parsed.fingerprint, description.fingerprint);
            let end = text.len() - 2;
            text.insert(end, 'x');
            let over = message(&text);
            assert!(over.len() < INCOMING);
            assert!(decode(&over).is_none());
            assert!(Description::parse(&text, answer).is_err());
        }
    }

    #[test]
    fn relayed_answers_preserve_every_identifier_octet_and_candidate() {
        use weaver_webrtc::sdp::{Allowed, Description};
        let addresses: Vec<_> = (1..=8)
            .map(|i| {
                let addr = if i % 2 == 0 {
                    ([11, 0, 0, i], 5000).into()
                } else {
                    ([0x2600, 0, 0, 0, 0, 0, 0, u16::from(i)], 5001).into()
                };
                Allowed::check(addr, |_| true).unwrap()
            })
            .collect();
        let budget = Arc::new(Budget::default());
        for byte in 0..=u8::MAX {
            let hash = Id20::new([byte; 20]);
            let ours = Id20::new([byte.wrapping_add(1); 20]);
            let to = Id20::new([byte.wrapping_add(2); 20]);
            let offer_id = Id20::new([byte.wrapping_add(3); 20]);
            let offer = Description::local([7; 24], [8; 32], None, &[]);
            let candidates = &addresses[..usize::from(byte) % 9];
            let reply = OutgoingAnswer {
                hash,
                to,
                offer_id,
                description: Description::local([byte; 24], [byte; 32], Some(&offer), candidates),
                _space: budget.reserve(Class::Signalling, OUTGOING).unwrap(),
            };
            let text = answer(hash, ours, &reply, 31).unwrap();
            let json: weaver_json::Value = weaver_json::from_str(&text).unwrap();
            assert_eq!(json["left"], 31);
            assert_eq!(id(json["to_peer_id"].as_str().unwrap()), Some(to));
            let Some(Incoming::Signal {
                hash: got_hash,
                peer,
                offer_id: got_id,
                answer: true,
                sdp,
            }) = decode(&text)
            else {
                panic!("answer lost in relay")
            };
            assert_eq!((got_hash, peer, got_id), (hash, ours, offer_id));
            let parsed = Description::parse(&sdp, true).unwrap();
            assert_eq!(parsed.fingerprint, [byte; 32]);
            assert!(
                parsed
                    .candidates
                    .iter()
                    .map(|c| c.address)
                    .eq(candidates.iter().map(|a| a.addr()))
            );
        }
    }

    // An identifier's octets go out as Latin-1 code points: the control ones
    // escaped, the rest as they are.
    #[test]
    fn an_answer_is_written_byte_for_byte() {
        use weaver_webrtc::sdp::Description;

        let octets = |first: u8| {
            let mut octets = [0; 20];
            for (octet, after) in octets.iter_mut().zip(0u8..) {
                *octet = first.wrapping_add(after);
            }
            Id20::new(octets)
        };
        let offer = Description::local([7; 24], [8; 32], None, &[]);
        let description = Description::local([1; 24], [2; 32], Some(&offer), &[]);
        let sdp = description.encode().replace("\r\n", r"\r\n");
        let reply = OutgoingAnswer {
            hash: octets(0),
            to: octets(0x18),
            offer_id: octets(0x50),
            description,
            _space: Arc::new(Budget::default())
                .reserve(Class::Signalling, OUTGOING)
                .unwrap(),
        };
        let expected = [
            r#"{"action":"announce","info_hash":""#,
            r"\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\b\t\n\u000b\f\r\u000e\u000f\u0010\u0011\u0012\u0013",
            r#"","peer_id":""#,
            "\u{78}\u{79}\u{7a}\u{7b}\u{7c}\u{7d}\u{7e}\u{7f}\u{80}\u{81}\u{82}\u{83}\u{84}\u{85}\u{86}\u{87}\u{88}\u{89}\u{8a}\u{8b}",
            r#"","to_peer_id":""#,
            r##"\u0018\u0019\u001a\u001b\u001c\u001d\u001e\u001f !\"#$%&'()*+"##,
            r#"","offer_id":""#,
            r"PQRSTUVWXYZ[\\]^_`abc",
            r#"","left":31,"answer":{"type":"answer","sdp":""#,
            &sdp,
            r#""}}"#,
        ]
        .concat();
        assert_eq!(
            answer(octets(0), octets(0x78), &reply, 31).unwrap(),
            expected
        );
    }

    #[test]
    fn relay_is_not_an_acknowledgement() {
        let hash = [0xff; 20];
        assert_eq!(id(&binary(&hash)).unwrap().0, hash);
        assert!(id(&"Ā".repeat(20)).is_none());
        let mut msg =
            weaver_json::json!({"action":"announce","info_hash":binary(&hash),"interval":120});
        assert!(matches!(
            decode(&msg.to_string()),
            Some(Incoming::Reply(_, Ok(_)))
        ));
        let refusal = weaver_json::json!({"action":"announce","info_hash":binary(&hash),
            "failure reason":"retry later","interval":180,"min interval":360});
        assert!(matches!(decode(&refusal.to_string()),
            Some(Incoming::Reply(_, Err(refusal))) if refusal.retry_interval == Duration::from_secs(360)));
        msg.as_object_mut()
            .unwrap()
            .insert("answer", weaver_json::Value::Null);
        assert!(decode(&msg.to_string()).is_none());
        msg.as_object_mut()
            .unwrap()
            .insert("answer", weaver_json::json!({"type":"answer","sdp":"v=0"}));
        assert!(decode(&msg.to_string()).is_none());
        msg.as_object_mut()
            .unwrap()
            .insert("offer_id", binary(&hash));
        msg.as_object_mut()
            .unwrap()
            .insert("peer_id", binary(&hash));
        assert!(matches!(
            decode(&msg.to_string()),
            Some(Incoming::Signal { answer: true, .. })
        ));
        assert!(matches!(
            decode(r#"{"action":"announce","failure reason":"no"}"#),
            Some(Incoming::Unassigned)
        ));
    }
}
