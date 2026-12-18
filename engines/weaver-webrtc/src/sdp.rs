// SPDX-License-Identifier: GPL-3.0-or-later
//! The single bundled SCTP data section used by WebTorrent. No name resolution.
use std::{
    fmt::Write,
    net::{IpAddr, SocketAddr},
};
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setup {
    ActPass,
    Active,
    Passive,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Size,
    Format,
    Media,
    Credentials,
    Fingerprint,
    Role,
    Port,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allowed(SocketAddr);
impl Allowed {
    /// Canonicalize first so the caller's route, filter and ban checks see
    /// exactly the same address as the eventual datagram sender.
    pub fn check(addr: SocketAddr, permit: impl FnOnce(SocketAddr) -> bool) -> Option<Self> {
        let ip = addr.ip().to_canonical();
        let addr = SocketAddr::new(ip, addr.port());
        let public = match ip {
            IpAddr::V4(v) => {
                let [a, b, c, _] = v.octets();
                !(v.is_private()
                    || v.is_loopback()
                    || v.is_link_local()
                    || v.is_documentation()
                    || a == 0
                    || a >= 224
                    || (a == 100 && (64..128).contains(&b))
                    || (a == 198 && (18..20).contains(&b))
                    || (a == 192 && b == 0 && c == 0))
            }
            IpAddr::V6(v) => {
                let [a, b, ..] = v.segments();
                (0x2000..0x4000).contains(&a)
                    && !(a == 0x2001 && (b == 0xdb8 || b < 0x200))
                    && a != 0x2002
                    && !(0x3fff == a && b < 0x1000)
            }
        };
        (public && addr.port() != 0 && permit(addr)).then_some(Self(addr))
    }
    pub fn addr(self) -> SocketAddr {
        self.0
    }
}
#[derive(Clone, Copy)]
pub struct Candidate {
    pub address: SocketAddr,
    pub priority: u32,
}

#[derive(Clone)]
pub struct Description {
    pub(crate) ufrag: String,
    pub(crate) password: Zeroizing<String>,
    integrity: std::sync::OnceLock<aws_lc_rs::hmac::Key>,
    pub fingerprint: [u8; 32],
    pub setup: Setup,
    pub port: u16,
    pub max_message_size: usize,
    pub candidates: Vec<Candidate>,
    mid: String,
}
pub(crate) fn token(s: &str, min: usize) -> bool {
    (min..=256).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
}
fn candidate(line: &str) -> Option<Candidate> {
    let mut fields = line.split_ascii_whitespace();
    fields.next()?;
    if fields.next()? != "1" || !fields.next()?.eq_ignore_ascii_case("udp") {
        return None;
    }
    let priority = fields.next()?.parse::<u32>().ok()?;
    let ip = fields.next()?.parse::<IpAddr>().ok()?;
    let port = fields.next()?.parse().ok()?;
    if fields.next()? != "typ" || !matches!(fields.next()?, "host" | "srflx" | "prflx" | "relay") {
        return None;
    }
    Some(Candidate {
        address: Allowed::check(SocketAddr::new(ip, port), |_| true)?.addr(),
        priority,
    })
}
pub(crate) const MAX_CANDIDATES: usize = 16;

// Keep the best distinct addresses, regardless of the order on the wire.
// Both the search and the insertion touch at most MAX_CANDIDATES entries.
fn remember(list: &mut Vec<Candidate>, c: Candidate) {
    if let Some(i) = list.iter().position(|old| old.address == c.address) {
        if list[i].priority >= c.priority {
            return;
        }
        list.remove(i);
    }
    let at = list.partition_point(|old| old.priority >= c.priority);
    if at < MAX_CANDIDATES {
        if list.len() == MAX_CANDIDATES {
            list.pop();
        }
        list.insert(at, c);
    }
}
fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(text, "{b:02x}").unwrap()
    }
    text
}
impl Description {
    // Reuse the prepared key for this credential only. Inbound packets
    // must pass the authentication budget before the first preparation.
    pub(crate) fn integrity(&self) -> &aws_lc_rs::hmac::Key {
        self.integrity
            .get_or_init(|| crate::stun::integrity_key(&self.password))
    }

    pub fn local(
        random: [u8; 24],
        fingerprint: [u8; 32],
        remote_offer: Option<&Self>,
        addresses: &[Allowed],
    ) -> Self {
        let setup = match remote_offer.map(|r| r.setup) {
            None => Setup::ActPass,
            Some(Setup::Active) => Setup::Passive,
            Some(_) => Setup::Active,
        };
        Self {
            ufrag: hex(&random[..8]),
            password: Zeroizing::new(hex(&random[8..])),
            integrity: Default::default(),
            fingerprint,
            setup,
            port: 5000,
            max_message_size: 262144,
            mid: remote_offer.map_or_else(|| "0".into(), |d| d.mid.clone()),
            candidates: addresses
                .iter()
                .take(8)
                .enumerate()
                .map(|(i, a)| Candidate {
                    address: a.addr(),
                    priority: 2130706431 - i as u32 * 256,
                })
                .collect(),
        }
    }
    pub fn ufrag(&self) -> &str {
        &self.ufrag
    }
    pub fn parse(text: &str, answer: bool) -> Result<Self, Error> {
        if text.len() > 65536 {
            return Err(Error::Size);
        }
        let (mut user, mut pwd, mut role, mut port, mut mid, mut limit) =
            (None, None, None, None, None, None);
        // The sha-256 fingerprint at session level and at media level. Other
        // algorithms are not verified, so their lines are skipped.
        let (mut session_pin, mut media_pin): (Option<&str>, Option<&str>) = (None, None);
        let mut media = false;
        let mut candidates = Vec::new();
        let mut lines = text.lines();
        if lines.next() != Some("v=0") {
            return Err(Error::Format);
        }
        for line in lines {
            if line.as_bytes().iter().any(|b| matches!(b, 0 | b'\r')) {
                return Err(Error::Format);
            }
            if let Some(m) = line.strip_prefix("m=") {
                let mut it = m.split_ascii_whitespace();
                if media
                    || it.next() != Some("application")
                    || it.next().and_then(|v| v.parse::<u16>().ok()).unwrap_or(0) == 0
                    || it.next() != Some("UDP/DTLS/SCTP")
                    || it.next() != Some("webrtc-datachannel")
                    || it.next().is_some()
                {
                    return Err(Error::Media);
                }
                media = true;
                continue;
            }
            let Some((name, value)) = line.strip_prefix("a=").and_then(|s| s.split_once(':'))
            else {
                continue;
            };
            let slot = match name {
                "ice-ufrag" => &mut user,
                "ice-pwd" => &mut pwd,
                "fingerprint" => {
                    let Some((algorithm, hash)) = value.split_once(' ') else {
                        continue;
                    };
                    if !algorithm.eq_ignore_ascii_case("sha-256") {
                        continue;
                    }
                    let pin = if media {
                        &mut media_pin
                    } else {
                        &mut session_pin
                    };
                    if let Some(previous) = pin.replace(hash)
                        && !previous.eq_ignore_ascii_case(hash)
                    {
                        return Err(Error::Format);
                    }
                    continue;
                }
                "setup" => &mut role,
                "mid" if media => &mut mid,
                "sctp-port" if media => &mut port,
                "max-message-size" if media => &mut limit,
                "candidate" if media => {
                    if let Some(c) = candidate(value) {
                        remember(&mut candidates, c)
                    }
                    continue;
                }
                _ => continue,
            };
            if let Some(previous) = slot.replace(value)
                && previous != value
            {
                return Err(Error::Format);
            }
        }
        if !media {
            return Err(Error::Media);
        }
        let ufrag = user
            .filter(|v| token(v, 4))
            .ok_or(Error::Credentials)?
            .to_owned();
        let password = Zeroizing::new(
            pwd.filter(|v| token(v, 22))
                .ok_or(Error::Credentials)?
                .to_owned(),
        );
        let setup = match role {
            Some("actpass") if !answer => Setup::ActPass,
            Some("active") => Setup::Active,
            Some("passive") => Setup::Passive,
            _ => return Err(Error::Role),
        };
        // A media-level fingerprint applies over a session-level one
        // (RFC 8122 section 5).
        let hash = media_pin.or(session_pin).ok_or(Error::Fingerprint)?;
        if hash.len() != 95 {
            return Err(Error::Fingerprint);
        }
        let mut fingerprint = [0; 32];
        let mut parts = hash.split(':');
        for byte in &mut fingerprint {
            *byte = parts
                .next()
                .filter(|p| p.len() == 2 && p.bytes().all(|b| b.is_ascii_hexdigit()))
                .and_then(|p| u8::from_str_radix(p, 16).ok())
                .ok_or(Error::Fingerprint)?;
        }
        let port = port
            .and_then(|p| p.parse::<u16>().ok())
            .filter(|p| *p > 0)
            .ok_or(Error::Port)?;
        let max_message_size = limit
            .unwrap_or("65536")
            .parse::<u64>()
            .map_err(|_| Error::Size)?
            .min(usize::MAX as u64) as usize;
        let mid = mid.unwrap_or("0");
        if mid.is_empty() || mid.len() > 64 || !mid.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::Media);
        }
        Ok(Self {
            ufrag,
            password,
            integrity: Default::default(),
            fingerprint,
            setup,
            port,
            max_message_size,
            candidates,
            mid: mid.into(),
        })
    }

    pub fn encode(&self) -> Zeroizing<String> {
        let id = u64::from_str_radix(&self.ufrag, 16).unwrap_or(1) >> 1;
        let mut s = Zeroizing::new(format!(
            "v=0\r\no=- {id} 2 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\na=group:BUNDLE {}\r\nm=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\nc=IN IP4 0.0.0.0\r\na=mid:{}\r\na=ice-ufrag:{}\r\na=ice-pwd:{}\r\na=fingerprint:sha-256 ",
            self.mid,
            self.mid,
            self.ufrag,
            self.password.as_str()
        ));
        for (i, b) in self.fingerprint.iter().enumerate() {
            if i > 0 {
                s.push(':')
            }
            write!(s, "{b:02X}").unwrap();
        }
        let role = match self.setup {
            Setup::ActPass => "actpass",
            Setup::Active => "active",
            Setup::Passive => "passive",
        };
        write!(
            s,
            "\r\na=setup:{role}\r\na=sctp-port:{}\r\na=max-message-size:{}\r\n",
            self.port, self.max_message_size
        )
        .unwrap();
        for (i, c) in self.candidates.iter().enumerate() {
            write!(
                s,
                "a=candidate:{} 1 UDP {} {} {} typ host\r\n",
                i + 1,
                c.priority,
                c.address.ip(),
                c.address.port()
            )
            .unwrap();
        }
        s.push_str("a=end-of-candidates\r\n");
        s
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_offers_and_answers_preserve_candidate_order_and_limits() {
        let mut addresses = Vec::new();
        for n in 1..=8u8 {
            let port = 5000 + u16::from(n);
            let address = if n.is_multiple_of(2) {
                ([0x2600, 1, 0, 0, 0, 0, 0, u16::from(n)], port).into()
            } else {
                ([11, 1, 2, n], port).into()
            };
            addresses.push(Allowed::check(address, |_| true).unwrap());
            let offer = Description::local([n; 24], [n; 32], None, &addresses);
            let answer = Description::local([!n; 24], [!n; 32], Some(&offer), &addresses);
            for (mut local, answering) in [(offer, false), (answer, true)] {
                for limit in [0, 1, 16_384, 65_536, 262_144] {
                    local.max_message_size = limit;
                    local.port = port;
                    let encoded = local.encode();
                    let parsed = Description::parse(&encoded, answering).unwrap();
                    assert_eq!(parsed.max_message_size, limit);
                    assert_eq!(parsed.port, port);
                    assert!(
                        parsed
                            .candidates
                            .iter()
                            .map(|c| c.address)
                            .eq(addresses.iter().map(|c| c.addr()))
                    );
                    assert!(parsed.encode() == encoded);
                }
            }
        }
    }

    // Several fingerprint lines: the sha-256 one is the pin, at either level,
    // and a media-level one applies over a session-level one. Only a
    // description with no sha-256 line is refused.
    #[test]
    fn the_sha_256_fingerprint_is_the_pin_among_several() {
        let a = Allowed::check("8.8.8.8:4444".parse().unwrap(), |_| true).unwrap();
        let s = Description::local([4; 24], [7; 32], None, &[a]).encode();
        let line = s.lines().find(|l| l.starts_with("a=fingerprint:")).unwrap();
        let sha1 =
            "a=fingerprint:sha-1 AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD";
        let sha512 = format!("a=fingerprint:sha-512 {}", ["0F"; 64].join(":"));
        let other = format!("a=fingerprint:sha-256 {}", ["09"; 32].join(":"));
        let parse = |text: &str| Description::parse(text, false).map(|d| d.fingerprint);

        // Another algorithm before and after the sha-256 line.
        let mixed = s.replace(line, &format!("{sha1}\r\n{line}\r\n{sha512}"));
        assert_eq!(parse(&mixed), Ok([7; 32]));
        // An identical duplicate, in either case.
        let twice = s.replace(line, &format!("{line}\r\n{}", line.to_ascii_lowercase()));
        assert_eq!(parse(&twice), Ok([7; 32]));
        // Session level only, beside another algorithm at media level.
        let session =
            s.replace(line, &sha512)
                .replacen("t=0 0\r\n", &format!("t=0 0\r\n{line}\r\n"), 1);
        assert_eq!(parse(&session), Ok([7; 32]));
        // Media level over session level.
        let both = s.replacen("t=0 0\r\n", &format!("t=0 0\r\n{other}\r\n"), 1);
        assert_eq!(parse(&both), Ok([7; 32]));
        // No sha-256 line anywhere.
        let none = s.replace(line, &format!("{sha1}\r\n{sha512}"));
        assert_eq!(parse(&none), Err(Error::Fingerprint));
        // Two different sha-256 pins at one level cannot both be the pin.
        let conflict = s.replace(line, &format!("{line}\r\n{other}"));
        assert_eq!(parse(&conflict), Err(Error::Format));
    }

    #[test]
    fn offer_and_passive_answer() {
        let a = Allowed::check("8.8.8.8:4444".parse().unwrap(), |_| true).unwrap();
        let offer = Description::local([4; 24], [7; 32], None, &[a]);
        let s = offer.encode();
        assert_eq!(Description::parse(&s, true).err(), Some(Error::Role));
        let answer = Description::parse(&s.replace("actpass", "passive"), true).unwrap();
        assert_eq!(answer.fingerprint, [7; 32]);
        assert_eq!(answer.setup, Setup::Passive);
        assert_eq!(answer.candidates[0].address, a.addr());
        let hidden = s.replace("8.8.8.8", "random.local");
        assert!(
            Description::parse(&hidden, false)
                .unwrap()
                .candidates
                .is_empty()
        );
    }
    #[test]
    fn only_distinct_public_addresses_spend_candidate_slots() {
        let mut s = Description::local([1; 24], [2; 32], None, &[]).encode();
        for n in 1..=16 {
            writeln!(s, "a=candidate:1 1 UDP 99 10.0.0.{n} 1234 typ host").unwrap();
            writeln!(s, "a=candidate:2 1 UDP {n} 8.8.8.{n} 1234 typ host").unwrap();
        }
        s.push_str("a=candidate:3 1 UDP 18 ::ffff:8.8.8.2 1234 typ host\r\n");
        s.push_str("a=candidate:4 1 UDP 17 8.8.8.17 1234 typ host\r\n");
        let list = Description::parse(&s, false).unwrap().candidates;
        assert_eq!(list.len(), 16);
        assert_eq!(list[0].address, "8.8.8.2:1234".parse().unwrap());
        assert_eq!(list[1].priority, 17);
        assert_eq!(list.last().unwrap().priority, 3);
    }
    #[test]
    fn policy_applies_to_canonical_addresses() {
        for addr in [
            "[::ffff:127.0.0.1]:1",
            "[fe80::2]:1",
            "[2001:db8::1]:3",
            "10.0.0.1:1",
            "192.0.2.3:1",
            "8.8.8.8:0",
            "100.64.0.1:7",
        ] {
            assert!(Allowed::check(addr.parse().unwrap(), |_| true).is_none())
        }
        assert!(Allowed::check("[::ffff:8.8.8.8]:1".parse().unwrap(), |a| !a.is_ipv4()).is_none());
    }
}
