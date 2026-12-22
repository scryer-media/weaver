// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Pairing another device with the Android app that runs this server: the
// short code the app shows, what a wrong one costs, and the token a right one
// is exchanged for.
//
// The code lives here in memory and nowhere else: no log, event, metric or
// diagnostics section names it. It exists only while the app holds pairing
// open.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use weaver_server_base::security::canonical_ip;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;

use super::oidc_sign_in::{Clock, SystemClock, unix};
use super::{
    DevicePlatform, OsRandom, PairedDeviceQueries, RandomSource, RandomUnavailable,
    SETUP_CODE_ALPHABET, hash_api_key, normalize_setup_code,
};

pub const PAIRING_CODE_LENGTH: usize = 6;
pub const PAIRING_CODE_TTL_SECS: i64 = 5 * 60;
// Wrong tries, from anyone, that discard the code.
pub const MAX_WRONG_TRIES: usize = 5;
// How long pairing then stays paused.
pub const PAIRING_PAUSE_SECS: i64 = 60;
// Wrong tries one address may make inside the window, whichever codes they
// were for: what the sign-in limiter allows a client.
pub const MAX_PEER_FAILURES: usize = 5;
pub const PEER_FAILURE_WINDOW_SECS: i64 = 60;

const TOKEN_BYTES: usize = 32;
// One IPv6 host commonly holds a whole /64, so a client is its /64.
const IPV6_CLIENT_PREFIX: u32 = 64;

// The code on show. Times are Unix seconds.
#[derive(Clone, PartialEq, Eq)]
pub struct PairingCode {
    pub code: String,
    pub expires_at: i64,
}

// What the app shows: a code, or how long pairing stays paused.
#[derive(Clone, PartialEq, Eq)]
pub enum Pairing {
    Open(PairingCode),
    Paused { until: i64 },
}

// A device that was just paired. The token is handed out this once.
pub struct NewPairedDevice {
    pub id: i64,
    pub token: String,
}

// Why a device was not paired.
#[derive(Debug, thiserror::Error)]
pub enum PairRefusal {
    #[error("the code is wrong")]
    WrongCode,
    #[error("too many wrong codes; try again in {seconds} seconds")]
    Paused { seconds: i64 },
    #[error("no pairing code is on show")]
    Closed,
    #[error("the most devices are already paired")]
    TooManyDevices,
    #[error("no random bytes are available")]
    RandomUnavailable,
    #[error("the storage failed")]
    Storage(#[from] StateError),
    #[error("the storage task stopped")]
    Stopped,
}

// The code a refusal of another device goes by, over HTTP and GraphQL alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairingErrorCode {
    // There is no app around this server to show a code.
    Unavailable,
    OtherDevicesOff,
    WrongCode,
    Paused,
    Closed,
    TooManyDevices,
    RandomUnavailable,
    Internal,
}

impl PairingErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "OTHER_DEVICES_UNAVAILABLE",
            Self::OtherDevicesOff => "OTHER_DEVICES_OFF",
            Self::WrongCode => "PAIR_CODE_WRONG",
            Self::Paused => "PAIRING_PAUSED",
            Self::Closed => "PAIRING_CLOSED",
            Self::TooManyDevices => "PAIRED_DEVICES_FULL",
            Self::RandomUnavailable => "RANDOM_UNAVAILABLE",
            Self::Internal => "INTERNAL",
        }
    }
}

impl PairRefusal {
    pub fn code(&self) -> PairingErrorCode {
        match self {
            Self::WrongCode => PairingErrorCode::WrongCode,
            Self::Paused { .. } => PairingErrorCode::Paused,
            Self::Closed => PairingErrorCode::Closed,
            Self::TooManyDevices => PairingErrorCode::TooManyDevices,
            Self::RandomUnavailable => PairingErrorCode::RandomUnavailable,
            Self::Storage(_) | Self::Stopped => PairingErrorCode::Internal,
        }
    }
}

struct OpenCode {
    shown: PairingCode,
    wrong: usize,
}

struct PeerFailures {
    count: usize,
    first: i64,
}

#[derive(Default)]
struct State {
    open: Option<OpenCode>,
    paused_until: Option<i64>,
    // Never more than a few: each entry is a wrong try that also counted
    // against the code, and an entry leaves with its window.
    peers: HashMap<IpAddr, PeerFailures>,
}

impl State {
    // Drops what time has ended.
    fn settle(&mut self, now: i64) {
        self.open.take_if(|open| open.shown.expires_at <= now);
        self.paused_until.take_if(|until| *until <= now);
        self.peers
            .retain(|_, failures| now - failures.first < PEER_FAILURE_WINDOW_SECS);
    }
}

struct Inner {
    clock: Box<dyn Clock>,
    random: Box<dyn RandomSource>,
    state: Mutex<State>,
}

#[derive(Clone)]
pub struct PairingService(Arc<Inner>);

impl std::fmt::Debug for PairingService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PairingService").finish_non_exhaustive()
    }
}

impl Default for PairingService {
    fn default() -> Self {
        Self::with_parts(Box::new(SystemClock), Box::new(OsRandom))
    }
}

impl PairingService {
    pub fn with_parts(clock: Box<dyn Clock>, random: Box<dyn RandomSource>) -> Self {
        Self(Arc::new(Inner {
            clock,
            random,
            state: Mutex::new(State::default()),
        }))
    }

    fn now(&self) -> i64 {
        unix(self.0.clock.now())
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Holds pairing open: the code on show, or a new one when there is none
    // left, unless wrong tries have paused pairing.
    pub fn open(&self) -> Result<Pairing, RandomUnavailable> {
        let now = self.now();
        let mut state = self.state();
        state.settle(now);
        if let Some(until) = state.paused_until {
            return Ok(Pairing::Paused { until });
        }
        if let Some(open) = &state.open {
            return Ok(Pairing::Open(open.shown.clone()));
        }
        let shown = PairingCode {
            code: draw_code(&*self.0.random)?,
            expires_at: now + PAIRING_CODE_TTL_SECS,
        };
        state.open = Some(OpenCode {
            shown: shown.clone(),
            wrong: 0,
        });
        Ok(Pairing::Open(shown))
    }

    // Discards the code. A pause, and what each address has tried, stay.
    pub fn close(&self) {
        self.state().open = None;
    }

    // Judges a code from `peer`. A right one is used up and answered with the
    // new device's token.
    fn claim(&self, entered: &str, peer: IpAddr) -> Result<String, PairRefusal> {
        let now = self.now();
        let peer = client(peer);
        let mut state = self.state();
        state.settle(now);
        if let Some(until) = state.paused_until {
            return Err(PairRefusal::Paused {
                seconds: until - now,
            });
        }
        let State {
            open,
            paused_until,
            peers,
        } = &mut *state;
        let Some(code) = open else {
            return Err(PairRefusal::Closed);
        };
        if let Some(failures) = peers.get(&peer)
            && failures.count >= MAX_PEER_FAILURES
        {
            return Err(PairRefusal::Paused {
                seconds: failures.first + PEER_FAILURE_WINDOW_SECS - now,
            });
        }
        // Compared as hashes, so the time taken says nothing about the code.
        let entered = hash_api_key(&normalize_setup_code(entered));
        if entered != hash_api_key(&code.shown.code) {
            peers
                .entry(peer)
                .or_insert(PeerFailures {
                    count: 0,
                    first: now,
                })
                .count += 1;
            code.wrong += 1;
            if code.wrong >= MAX_WRONG_TRIES {
                *open = None;
                *paused_until = Some(now + PAIRING_PAUSE_SECS);
            }
            return Err(PairRefusal::WrongCode);
        }
        let mut token = [0u8; TOKEN_BYTES];
        self.0
            .random
            .fill(&mut token)
            .map_err(|RandomUnavailable| PairRefusal::RandomUnavailable)?;
        *open = None;
        peers.remove(&peer);
        Ok(token.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    // Pairs the device that sent `entered`.
    pub async fn pair(
        &self,
        db: &Database,
        entered: &str,
        peer: IpAddr,
        platform: DevicePlatform,
    ) -> Result<NewPairedDevice, PairRefusal> {
        let token = self.claim(entered, peer)?;
        let hash = hash_api_key(&token);
        let now = self.now();
        let db = db.clone();
        let id = tokio::task::spawn_blocking(move || db.insert_paired_device(&hash, platform, now))
            .await
            .map_err(|_| PairRefusal::Stopped)??
            .ok_or(PairRefusal::TooManyDevices)?;
        Ok(NewPairedDevice { id, token })
    }
}

fn client(peer: IpAddr) -> IpAddr {
    match canonical_ip(peer) {
        IpAddr::V4(address) => IpAddr::V4(address),
        IpAddr::V6(address) => {
            let prefix = u128::MAX << (128 - IPV6_CLIENT_PREFIX);
            IpAddr::V6(Ipv6Addr::from_bits(address.to_bits() & prefix))
        }
    }
}

// A code uniform over the alphabet the setup code uses, which leaves out the
// characters that read alike.
fn draw_code(random: &dyn RandomSource) -> Result<String, RandomUnavailable> {
    // The largest multiple of the alphabet's length in a byte: every byte
    // below it is a character with equal probability.
    let limit = 256 / SETUP_CODE_ALPHABET.len() * SETUP_CODE_ALPHABET.len();
    let mut code = String::with_capacity(PAIRING_CODE_LENGTH);
    let mut bytes = [0u8; 16];
    while code.len() < PAIRING_CODE_LENGTH {
        random.fill(&mut bytes)?;
        code.extend(
            bytes
                .iter()
                .map(|byte| usize::from(*byte))
                .filter(|byte| *byte < limit)
                .map(|byte| char::from(SETUP_CODE_ALPHABET[byte % SETUP_CODE_ALPHABET.len()]))
                .take(PAIRING_CODE_LENGTH - code.len()),
        );
    }
    Ok(code)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::*;

    const START: u64 = 1_800_000_000;

    #[derive(Clone)]
    struct SetClock(Arc<AtomicU64>);

    impl SetClock {
        fn advance(&self, seconds: i64) {
            self.0
                .fetch_add(seconds.try_into().unwrap(), Ordering::SeqCst);
        }
    }

    impl Clock for SetClock {
        fn now(&self) -> SystemTime {
            UNIX_EPOCH + Duration::from_secs(self.0.load(Ordering::SeqCst))
        }
    }

    // Counts up from zero, so every draw differs and is known.
    struct Counting(AtomicU8);

    impl RandomSource for Counting {
        fn fill(&self, buffer: &mut [u8]) -> Result<(), RandomUnavailable> {
            for byte in buffer {
                *byte = self.0.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    struct NoRandom;

    impl RandomSource for NoRandom {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomUnavailable> {
            Err(RandomUnavailable)
        }
    }

    fn service() -> (PairingService, SetClock) {
        let clock = SetClock(Arc::new(AtomicU64::new(START)));
        let service = PairingService::with_parts(
            Box::new(clock.clone()),
            Box::new(Counting(AtomicU8::new(0))),
        );
        (service, clock)
    }

    fn code(service: &PairingService) -> PairingCode {
        match service.open().unwrap() {
            Pairing::Open(code) => code,
            Pairing::Paused { until } => panic!("paused until {until}"),
        }
    }

    fn peer(last: u8) -> IpAddr {
        IpAddr::from([192, 0, 2, last])
    }

    #[test]
    fn a_code_is_six_characters_that_cannot_be_misread() {
        let (service, _) = service();
        let first = code(&service).code;
        // Bytes 0 to 5 are the alphabet's first six characters.
        assert_eq!(first, "ABCDEF");
        let mut alphabet = SETUP_CODE_ALPHABET.to_vec();
        alphabet.sort_unstable();
        assert_eq!(alphabet, b"23456789ABCDEFGHJKMNPQRSTUVWXYZ");
        // 248 and up would favour the first characters, and are passed over.
        struct High(AtomicU8);
        impl RandomSource for High {
            fn fill(&self, buffer: &mut [u8]) -> Result<(), RandomUnavailable> {
                let byte = match self.0.fetch_add(1, Ordering::SeqCst) {
                    0 => 248,
                    _ => 247,
                };
                buffer.fill(byte);
                Ok(())
            }
        }
        assert_eq!(draw_code(&High(AtomicU8::new(0))).unwrap(), "999999");
    }

    #[test]
    fn without_random_bytes_there_is_no_code() {
        let service = PairingService::with_parts(Box::new(SystemClock), Box::new(NoRandom));
        assert!(service.open().is_err());
        assert!(matches!(
            service.claim("ABCDEF", peer(1)),
            Err(PairRefusal::Closed)
        ));
    }

    #[test]
    fn a_code_lasts_five_minutes_and_one_use() {
        let (service, clock) = service();
        assert!(matches!(
            service.claim("ABCDEF", peer(1)),
            Err(PairRefusal::Closed)
        ));
        let shown = code(&service);
        assert_eq!(
            shown.expires_at,
            i64::try_from(START).unwrap() + PAIRING_CODE_TTL_SECS
        );
        clock.advance(PAIRING_CODE_TTL_SECS - 1);
        assert!(code(&service) == shown, "asked again, the same code");
        clock.advance(1);
        assert!(matches!(
            service.claim(&shown.code, peer(1)),
            Err(PairRefusal::Closed)
        ));
        let next = code(&service);
        assert!(next.code != shown.code);
        assert_eq!(service.claim(&next.code, peer(1)).unwrap().len(), 64);
        assert!(matches!(
            service.claim(&next.code, peer(1)),
            Err(PairRefusal::Closed)
        ));
        let closed = code(&service);
        service.close();
        assert!(matches!(
            service.claim(&closed.code, peer(1)),
            Err(PairRefusal::Closed)
        ));
    }

    #[test]
    fn a_code_is_read_as_people_type_it() {
        for typed in ["abc-def", " ABC DEF ", "AbCdEf", "a-b-c-d-e-f"] {
            let (service, _) = service();
            assert_eq!(code(&service).code, "ABCDEF");
            assert!(service.claim(typed, peer(1)).is_ok(), "{typed}");
        }
    }

    #[test]
    fn five_wrong_tries_from_anyone_discard_the_code_and_pause_pairing() {
        let (service, clock) = service();
        let shown = code(&service);
        for last in 1..=5 {
            assert!(matches!(
                service.claim("ZZZZZZ", peer(last)),
                Err(PairRefusal::WrongCode)
            ));
        }
        let until = i64::try_from(START).unwrap() + PAIRING_PAUSE_SECS;
        assert!(service.open().unwrap() == Pairing::Paused { until });
        // Closing the screen is no way out of the pause.
        service.close();
        clock.advance(20);
        assert!(matches!(
            service.claim(&shown.code, peer(9)),
            Err(PairRefusal::Paused { seconds: 40 })
        ));
        clock.advance(40);
        assert!(code(&service).code != shown.code);
        assert!(matches!(
            service.claim(&shown.code, peer(9)),
            Err(PairRefusal::WrongCode)
        ));
    }

    #[test]
    fn one_address_is_limited_across_codes() {
        let (service, clock) = service();
        for _ in 0..4 {
            code(&service);
            assert!(service.claim("ZZZZZZ", peer(1)).is_err());
        }
        // A new code starts its own count of wrong tries, not the address's.
        service.close();
        code(&service);
        assert!(matches!(
            service.claim("ZZZZZZ", peer(1)),
            Err(PairRefusal::WrongCode)
        ));
        let shown = code(&service);
        clock.advance(10);
        assert!(matches!(
            service.claim(&shown.code, peer(1)),
            Err(PairRefusal::Paused { seconds: 50 })
        ));
        assert!(service.claim(&shown.code, peer(2)).is_ok());
        clock.advance(50);
        let shown = code(&service);
        assert!(service.claim(&shown.code, peer(1)).is_ok());
    }

    #[test]
    fn an_ipv6_client_is_its_prefix() {
        let of = |address: &str| client(address.parse().unwrap());
        assert_eq!(of("2001:db8::1"), of("2001:db8::ffff:2"));
        assert_ne!(of("2001:db8::1"), of("2001:db8:0:1::1"));
        assert_eq!(of("::ffff:192.0.2.1"), of("192.0.2.1"));
    }

    #[tokio::test]
    async fn the_most_devices_is_a_refusal_of_its_own() {
        let db = crate::Database::open_in_memory().unwrap();
        for index in 0..super::super::MAX_PAIRED_DEVICES {
            let hash = hash_api_key(&index.to_string());
            assert!(
                db.insert_paired_device(&hash, DevicePlatform::Other, 1)
                    .unwrap()
                    .is_some()
            );
        }
        let (service, _) = service();
        let shown = code(&service);
        let refused = service
            .pair(&db, &shown.code, peer(1), DevicePlatform::Mac)
            .await;
        assert!(matches!(refused, Err(PairRefusal::TooManyDevices)));
        assert_eq!(
            db.paired_devices().unwrap().len() as i64,
            super::super::MAX_PAIRED_DEVICES
        );
    }

    #[test]
    fn a_devices_last_use_is_written_once_in_ten_minutes() {
        use super::super::LAST_SEEN_INTERVAL_SECS;
        let db = crate::Database::open_in_memory().unwrap();
        let hash = hash_api_key("a token");
        let id = db
            .insert_paired_device(&hash, DevicePlatform::Ipad, 1_000)
            .unwrap()
            .unwrap();
        let due = 1_000 + LAST_SEEN_INTERVAL_SECS;
        assert!(!db.touch_paired_device(id, due - 1).unwrap());
        assert!(db.touch_paired_device(id, due).unwrap());
        assert!(!db.touch_paired_device(id, due + 1).unwrap());
        let stored = db.paired_device(&hash).unwrap().unwrap();
        assert_eq!((stored.paired_at, stored.last_seen_at), (1_000, due));
        assert_eq!(stored.platform, DevicePlatform::Ipad);
        assert!(db.delete_paired_device(id).unwrap());
        assert!(!db.delete_paired_device(id).unwrap());
        assert_eq!(db.paired_device(&hash).unwrap(), None);
    }

    #[test]
    fn a_browser_names_its_platform() {
        use DevicePlatform::*;
        for (agent, platform) in [
            (
                "Mozilla/5.0 (Linux; Android 16; Pixel 10) AppleWebKit/537.36 Chrome/150 Mobile Safari/537.36",
                AndroidPhone,
            ),
            (
                "Mozilla/5.0 (Android 15; Mobile; rv:140.0) Gecko/140.0 Firefox/140.0",
                AndroidPhone,
            ),
            (
                "Mozilla/5.0 (Linux; Android 15; SM-X910) AppleWebKit/537.36 Chrome/150 Safari/537.36",
                AndroidTablet,
            ),
            (
                "Mozilla/5.0 (iPhone; CPU iPhone OS 19_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
                Iphone,
            ),
            (
                "Mozilla/5.0 (iPad; CPU OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
                Ipad,
            ),
            (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Safari/605.1.15",
                Mac,
            ),
            (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/150",
                Windows,
            ),
            (
                "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0",
                Linux,
            ),
            (
                "Mozilla/5.0 (X11; CrOS x86_64 15000.0.0) AppleWebKit/537.36 Chrome/150",
                Other,
            ),
            ("curl/8.0", Other),
        ] {
            assert_eq!(
                DevicePlatform::from_user_agent(Some(agent)),
                platform,
                "{agent}"
            );
        }
        assert_eq!(DevicePlatform::from_user_agent(None), Other);
        for platform in DevicePlatform::ALL {
            assert_eq!(DevicePlatform::from_code(platform.code()), platform);
        }
        assert_eq!(DevicePlatform::from_code("a later one"), Other);
    }
}
