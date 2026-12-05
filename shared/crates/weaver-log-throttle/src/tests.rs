// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const WINDOW: Duration = Duration::from_secs(60);
const LEVEL: tracing::Level = tracing::Level::INFO;

#[test]
fn a_place_lets_one_line_through_a_window_and_counts_the_rest() {
    let throttle = Throttle::new();
    let start = Instant::now();
    assert_eq!(throttle.admit_at(WINDOW, start), Some(0));
    for _ in 0..500 {
        assert_eq!(throttle.admit_at(WINDOW, start), None);
    }
    assert_eq!(throttle.admit_at(WINDOW, start + WINDOW), Some(500));
    assert_eq!(throttle.admit_at(WINDOW, start + WINDOW * 2), Some(0));
}

#[test]
fn a_noisy_key_does_not_throttle_a_quiet_one() {
    let throttle = KeyedThrottle::default();
    let start = Instant::now();
    assert_eq!(throttle.admit_at(1u64, WINDOW, start), Some(0));
    for _ in 0..500 {
        assert_eq!(throttle.admit_at(1, WINDOW, start), None);
    }
    assert_eq!(throttle.admit_at(2, WINDOW, start), Some(0));
    assert_eq!(throttle.admit_at(1, WINDOW, start + WINDOW), Some(500));
    assert_eq!(throttle.admit_at(1, WINDOW, start + WINDOW * 2), Some(0));
}

#[test]
fn a_keyed_throttle_bounds_the_keys_it_remembers() {
    let throttle = KeyedThrottle::default();
    let start = Instant::now();
    for key in 0..(DEFAULT_MAX_KEYS as u64 * 2) {
        throttle.admit_at(key, WINDOW, start);
    }
    assert!(throttle.len() <= DEFAULT_MAX_KEYS);
}

#[test]
fn a_forgotten_key_lets_its_next_line_through() {
    let throttle = KeyedThrottle::default();
    let start = Instant::now();
    assert_eq!(throttle.admit_at("job", WINDOW, start), Some(0));
    assert_eq!(throttle.admit_at("job", WINDOW, start), None);
    throttle.forget(&"job");
    assert_eq!(throttle.admit_at("job", WINDOW, start), Some(0));
}

// Every line a place raises in one window goes out once at WARN and the
// rest at DEBUG; the macros compile for every form.
#[test]
fn the_macros_write_through_the_throttle() {
    let per_key = KeyedThrottle::<u32>::default();
    for n in 0..3u32 {
        warn_throttled!(every = WINDOW, n, "a place");
        info_throttled!(every = WINDOW, key = per_key => n % 2, n, "a key");
        error_throttled!(every = WINDOW, "an error");
        debug_throttled!(every = WINDOW, n, "a debug line");
        trace_throttled!(every = WINDOW, key = per_key => n % 2, "a trace line");
        log_throttled!(level = LEVEL, every = WINDOW, "a level in a constant");
        warn_throttled!(every = WINDOW, per = n % 2, n, "a key at this place");
        debug_throttled!(every = WINDOW, per = ("job", n), "a debug line per key");
    }
    assert_eq!(per_key.len(), 2);
}
