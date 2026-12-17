// SPDX-License-Identifier: GPL-3.0-or-later
//! Tracker identifiers are Latin-1 code points in JSON.
use super::*;
use serde_derive::{Deserialize, Serialize};
use weaver_webrtc::{dtls::Identity as Certificate, sdp::Description};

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
#[derive(Serialize)]
struct Offer {
    offer: Signal,
    offer_id: String,
}
#[derive(Serialize, Deserialize)]
struct Signal {
    sdp: String,
    #[serde(rename = "type")]
    kind: String,
}
#[derive(Serialize)]
struct Announce {
    action: &'static str,
    downloaded: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    event: Option<&'static str>,
    info_hash: String,
    left: u64,
    numwant: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    offers: Vec<Offer>,
    peer_id: String,
    uploaded: u64,
}
pub(super) struct Pending {
    pub until: Instant,
    pub id: [u8; 20],
    _slot: Grant,
    _space: Space,
    _offer: weaver_webrtc::ice::SentOffer,
    _certificate: Certificate,
}
pub(super) fn encode(
    ask: &Request,
    budget: &Arc<Budget>,
    now: Instant,
) -> anyhow::Result<(String, Vec<Pending>)> {
    let event = match ask.event {
        Some(TrackerRequestEvent::Started) => Some("started"),
        Some(TrackerRequestEvent::Completed) => Some("completed"),
        Some(TrackerRequestEvent::Stopped) => Some("stopped"),
        Some(TrackerRequestEvent::Paused) | None => None,
    };
    let mut data = Announce {
        action: "announce",
        downloaded: ask.stats.downloaded_bytes,
        event,
        info_hash: binary(&ask.hash.0),
        left: ask.stats.announced_left(),
        numwant: 0,
        offers: vec![],
        peer_id: binary(&ask.peer.0),
        uploaded: ask.stats.uploaded_bytes,
    };
    let mut pending = vec![];
    if event.is_none() || event == Some("started") {
        let cert = ask.cert.as_ref().context("missing offer certificate")?;
        for _ in 0..ask.wanted.min(10) {
            let Some(slot) = budget.reserve(Class::Offer, 1) else {
                break;
            };
            let Some(space) =
                budget.reserve_with_headroom(Class::Signalling, 1024, SOCKET_SPACE + INCOMING)
            else {
                break;
            };
            let id = random()?;
            let desc = Description::local(random()?, cert.fingerprint(), None, &[]);
            let sdp = desc.encode().to_string();
            data.offers.push(Offer {
                offer: Signal {
                    sdp,
                    kind: "offer".into(),
                },
                offer_id: binary(&id),
            });
            pending.push(Pending {
                until: now + Duration::from_secs(120),
                id,
                _slot: slot,
                _space: Space(Some(space)),
                _offer: weaver_webrtc::ice::SentOffer::new(desc),
                _certificate: cert.clone(),
            });
        }
    }
    loop {
        data.numwant = data.offers.len();
        let text = serde_json::to_string(&data)?;
        if text.len() <= OUTGOING {
            return Ok((text, pending));
        }
        anyhow::ensure!(data.offers.pop().is_some(), "announce too large");
        pending.pop();
    }
}

fn present<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}
#[derive(Deserialize)]
struct Envelope {
    #[serde(default, deserialize_with = "present")]
    action: Option<String>,
    info_hash: Option<String>,
    interval: Option<u32>,
    #[serde(rename = "min interval")]
    minimum: Option<u32>,
    complete: Option<u32>,
    incomplete: Option<u32>,
    #[serde(rename = "failure reason", default, deserialize_with = "present")]
    failure: Option<String>,
    #[serde(default, deserialize_with = "present")]
    peer_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    offer_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    offer: Option<Signal>,
    #[serde(default, deserialize_with = "present")]
    answer: Option<Signal>,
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
pub(super) fn decode(text: &str) -> Option<Incoming> {
    if text.len() > INCOMING {
        return None;
    }
    let e: Envelope = serde_json::from_str(text).ok()?;
    if e.action.as_deref() != Some("announce") && (e.action.is_some() || e.failure.is_none()) {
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
        (Some(o), None) if o.kind == "offer" => (o, false),
        (None, Some(a)) if a.kind == "answer" => (a, true),
        (None, None) if e.offer_id.is_none() && e.peer_id.is_none() => {
            if let Some(reason) = e.failure {
                let wait = e
                    .interval
                    .unwrap_or_default()
                    .max(e.minimum.unwrap_or_default());
                let retry =
                    Duration::from_secs(wait.into()).clamp(FLOOR, tracker_comms_http::MAX_INTERVAL);
                // Redact before truncating so the cut cannot expose part
                // of a tracker URL. Bound the retained status in UTF-8 bytes.
                let mut reason = redacted_tracker_text(&reason);
                reason.truncate(reason.floor_char_boundary(1024));
                reason.retain(|c| !c.is_control());
                return Some(Incoming::Reply(
                    hash,
                    Err(Refused {
                        reason,
                        retry_interval: retry,
                        failure: true,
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
    #[test]
    fn relay_is_not_an_acknowledgement() {
        let hash = [0xff; 20];
        assert_eq!(id(&binary(&hash)).unwrap().0, hash);
        assert!(id(&"Ā".repeat(20)).is_none());
        let mut msg =
            serde_json::json!({"action":"announce","info_hash":binary(&hash),"interval":120});
        assert!(matches!(
            decode(&msg.to_string()),
            Some(Incoming::Reply(_, Ok(_)))
        ));
        let refusal = serde_json::json!({"action":"announce","info_hash":binary(&hash),
            "failure reason":"retry later","interval":180,"min interval":360});
        assert!(matches!(decode(&refusal.to_string()),
            Some(Incoming::Reply(_, Err(refusal))) if refusal.retry_interval == Duration::from_secs(360)));
        msg["answer"] = serde_json::Value::Null;
        assert!(decode(&msg.to_string()).is_none());
        msg["answer"] = serde_json::json!({"type":"answer","sdp":"v=0"});
        assert!(decode(&msg.to_string()).is_none());
        msg["offer_id"] = binary(&hash).into();
        msg["peer_id"] = binary(&hash).into();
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
