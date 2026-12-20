// SPDX-License-Identifier: GPL-3.0-or-later
//! Measure two idle data channels on one thread, without a network or polling.
//! Run the idle_consent example on Linux or Android. Sample only after the
//! first consent exchange in each direction so setup is outside the interval.
use std::time::{Instant, SystemTime};
use weaver_webrtc::{
    connection::{Connection, Setup, State},
    dtls::Identity,
    ice::SentOffer,
    sdp::{Allowed, Description},
};

struct Usage {
    at: Instant,
    cpu_ns: u64,
    voluntary: u64,
    involuntary: u64,
}

impl Usage {
    fn read() -> Self {
        let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
        let count = |name: &str| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .expect("missing thread counter")
                .trim()
                .parse()
                .unwrap()
        };
        let stat = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap();
        Self {
            at: Instant::now(),
            cpu_ns: stat.split_whitespace().next().unwrap().parse().unwrap(),
            voluntary: count("voluntary_ctxt_switches:"),
            involuntary: count("nonvoluntary_ctxt_switches:"),
        }
    }
}

fn main() {
    let stamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let left = Identity::generate(stamp).unwrap();
    let right = Identity::generate(stamp).unwrap();
    let a = Allowed::check(([11, 0, 0, 1], 6881).into(), |_| true).unwrap();
    let b = Allowed::check(([11, 0, 0, 2], 6881).into(), |_| true).unwrap();
    let offer = Description::local([1; 24], left.fingerprint(), None, &[a]);
    let now = Instant::now();
    let (mut second, answer) = Connection::answer(
        offer.clone(),
        &[b],
        Setup {
            identity: &right,
            now,
            entropy: [2; 32],
            budget: Default::default(),
        },
        |addr| addr == a.addr(),
    )
    .unwrap();
    let mut first = Connection::offered(
        SentOffer::new(offer),
        answer,
        Setup {
            identity: &left,
            now,
            entropy: [3; 32],
            budget: Default::default(),
        },
        |addr| addr == b.addr(),
    )
    .unwrap();

    let mut packet = Vec::new();
    let mut opened = false;
    let mut start = None;
    let mut responses = [0; 2];
    let mut timer_returns = 0;
    let mut other = 0;
    loop {
        let now = Instant::now();
        let mut sent = false;
        for (i, count) in responses.iter_mut().enumerate() {
            let (src, dst, from, to) = if i == 0 {
                (&mut first, &mut second, a, b)
            } else {
                (&mut second, &mut first, b, a)
            };
            src.timeout(now);
            assert!(
                !matches!(src.state(), State::Closed(_)),
                "{:?}",
                src.state()
            );
            while let Some(target) = src
                .check(&mut packet, now)
                .or_else(|| src.transmit(&mut packet, now))
            {
                assert_eq!(target, to);
                if opened && packet.starts_with(&[1, 1]) {
                    *count += 1;
                } else if start.is_some() && !packet.starts_with(&[0, 1]) {
                    other += 1;
                }
                dst.receive(&mut packet, from, now);
                sent = true;
            }
        }
        if sent {
            continue;
        }
        if !opened && first.state() == State::Open && second.state() == State::Open {
            first.admitted();
            second.admitted();
            opened = true;
        }
        if start.is_none() && responses.iter().all(|&n| n > 0) {
            responses = [0; 2];
            start = Some(Usage::read());
        }
        if responses.iter().all(|&n| n >= 12) {
            break;
        }
        // Park until the next actual protocol event. A spurious return is
        // part of the measurement and never advances the protocol clock.
        let due = first
            .deadline()
            .into_iter()
            .chain(second.deadline())
            .min()
            .unwrap();
        while let Some(wait) = due.checked_duration_since(Instant::now()) {
            std::thread::park_timeout(wait);
            timer_returns += usize::from(start.is_some());
        }
    }
    let end = Usage::read();
    let start = start.unwrap();
    assert_eq!((first.state(), second.state()), (State::Open, State::Open));
    println!(
        "elapsed {:?}, responses {responses:?}, other packets {other}, timer returns {timer_returns}, voluntary switches {}, involuntary switches {}, thread CPU {} ns",
        end.at - start.at,
        end.voluntary - start.voluntary,
        end.involuntary - start.involuntary,
        end.cpu_ns - start.cpu_ns
    );
}
