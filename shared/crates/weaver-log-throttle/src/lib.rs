// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Rate limits for log lines that can repeat.
//!
//! A line that a loop, a retry, an article or a packet can raise must not
//! write once per turn. Each of these lets one line through a window and
//! counts the ones it holds back; the next line that gets through carries
//! that count as `suppressed_since_last`. A held-back line still goes out
//! at DEBUG, so nothing is lost to someone who asks for detail.
//!
//! One place in the code, one window:
//!
//! ```
//! # use std::time::Duration;
//! # let error = "refused";
//! weaver_log_throttle::warn_throttled!(
//!     every = Duration::from_secs(60),
//!     %error,
//!     "the tracker socket failed"
//! );
//! ```
//!
//! One window per key (a job, a torrent, a server), held where the keys
//! live:
//!
//! ```
//! # use std::time::Duration;
//! use weaver_log_throttle::KeyedThrottle;
//!
//! let per_job = KeyedThrottle::<u64>::default();
//! let job_id = 7;
//! weaver_log_throttle::warn_throttled!(
//!     every = Duration::from_secs(60),
//!     key = per_job => job_id,
//!     job_id,
//!     "article missing on every server"
//! );
//! ```
//!
//! Or one window per key at this place alone, with nothing to hold:
//!
//! ```
//! # use std::time::Duration;
//! let job_id = 7;
//! weaver_log_throttle::warn_throttled!(
//!     every = Duration::from_secs(60),
//!     per = job_id,
//!     job_id,
//!     "could not checkpoint the job"
//! );
//! ```
//!
//! `error_throttled!`, `warn_throttled!` and `info_throttled!` write the
//! held-back lines at DEBUG; `debug_throttled!`, `trace_throttled!` and
//! `log_throttled!` (any level) drop them.
//!
//! For a decision the line's own text depends on, `admit` answers the same
//! question directly: `Some(held back since the last)` or `None`.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

#[doc(hidden)]
pub mod __private {
    pub use tracing;

    use std::hash::{Hash, Hasher};

    /// The window a place's own keyed throttle keeps for `key`.
    pub type PlaceThrottle = std::sync::LazyLock<crate::KeyedThrottle<u64>>;

    /// `key` as the `u64` a place's own keyed throttle holds.
    pub fn key_of<K: Hash + ?Sized>(key: &K) -> u64 {
        let mut hasher = std::hash::DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish()
    }
}

// Milliseconds since an hour before the first throttle was asked, plus one,
// so zero means "never let a line through". The hour keeps an instant taken
// just before that first ask apart from the ones after it.
fn ms_since_start(now: Instant) -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    let start = *START.get_or_init(|| {
        let now = Instant::now();
        now.checked_sub(Duration::from_secs(3600)).unwrap_or(now)
    });
    u64::try_from(now.saturating_duration_since(start).as_millis())
        .unwrap_or(u64::MAX - 1)
        .saturating_add(1)
}

fn ms(interval: Duration) -> u64 {
    u64::try_from(interval.as_millis()).unwrap_or(u64::MAX)
}

/// One window, shared by every thread: a `static` per place in the code.
#[derive(Debug, Default)]
pub struct Throttle {
    // When a line last got through, as `ms_since_start`; zero for never.
    emitted_at: AtomicU64,
    suppressed: AtomicU64,
}

impl Throttle {
    pub const fn new() -> Self {
        Self {
            emitted_at: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
        }
    }

    /// Whether a line may go out now, and how many the window held back
    /// since the last one that did.
    pub fn admit(&self, interval: Duration) -> Option<u64> {
        self.admit_at(interval, Instant::now())
    }

    pub fn admit_at(&self, interval: Duration, now: Instant) -> Option<u64> {
        let now = ms_since_start(now);
        let last = self.emitted_at.load(Ordering::Acquire);
        let due = last == 0 || now.saturating_sub(last) >= ms(interval);
        if due
            && self
                .emitted_at
                .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            return Some(self.suppressed.swap(0, Ordering::AcqRel));
        }
        self.suppressed.fetch_add(1, Ordering::AcqRel);
        None
    }
}

// How many keys a `KeyedThrottle` remembers by default.
pub const DEFAULT_MAX_KEYS: usize = 256;

#[derive(Debug, Clone, Copy)]
struct Window {
    emitted_at: Instant,
    suppressed: u64,
}

/// One window per key. Nothing need tidy up after a key that goes away:
/// the map bounds itself, dropping expired windows first and, if every
/// window is still open, all of them. A lost window costs one extra line.
#[derive(Debug)]
pub struct KeyedThrottle<K> {
    windows: Mutex<HashMap<K, Window>>,
    max_keys: usize,
}

impl<K> Default for KeyedThrottle<K> {
    fn default() -> Self {
        Self::with_max_keys(DEFAULT_MAX_KEYS)
    }
}

impl<K> KeyedThrottle<K> {
    pub fn with_max_keys(max_keys: usize) -> Self {
        Self {
            windows: Mutex::new(HashMap::new()),
            max_keys: max_keys.max(1),
        }
    }
}

impl<K: Hash + Eq> KeyedThrottle<K> {
    /// Whether a line for `key` may go out now, and how many the key's
    /// window held back since the last one that did.
    pub fn admit(&self, key: K, interval: Duration) -> Option<u64> {
        self.admit_at(key, interval, Instant::now())
    }

    pub fn admit_at(&self, key: K, interval: Duration, now: Instant) -> Option<u64> {
        let mut windows = self.windows.lock();
        if let Some(window) = windows.get_mut(&key) {
            if now.saturating_duration_since(window.emitted_at) < interval {
                window.suppressed = window.suppressed.saturating_add(1);
                return None;
            }
            let suppressed = window.suppressed;
            *window = Window {
                emitted_at: now,
                suppressed: 0,
            };
            return Some(suppressed);
        }
        if windows.len() >= self.max_keys {
            windows.retain(|_, window| now.saturating_duration_since(window.emitted_at) < interval);
            if windows.len() >= self.max_keys {
                windows.clear();
            }
        }
        windows.insert(
            key,
            Window {
                emitted_at: now,
                suppressed: 0,
            },
        );
        Some(0)
    }

    /// Keeps only the windows whose key `keep` accepts.
    pub fn retain(&self, mut keep: impl FnMut(&K) -> bool) {
        self.windows.lock().retain(|key, _| keep(key));
    }

    /// When a line for `key` last got through, while its window is kept.
    pub fn last_emitted_at(&self, key: &K) -> Option<Instant> {
        self.windows.lock().get(key).map(|window| window.emitted_at)
    }

    /// Forgets `key`'s window: its next line goes out at once.
    pub fn forget(&self, key: &K) {
        self.windows.lock().remove(key);
    }

    /// How many keys hold a window.
    pub fn len(&self) -> usize {
        self.windows.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Writes a line at `$level` when `$admitted` (an `Option<u64>` from a
/// throttle's `admit`) lets it through, with `suppressed_since_last`, and at
/// DEBUG otherwise.
#[macro_export]
macro_rules! event_throttled {
    ($admitted:expr, $level:ident, $($field:tt)*) => {
        match $admitted {
            ::std::option::Option::Some(suppressed_since_last) => {
                $crate::__private::tracing::event!(
                    $crate::__private::tracing::Level::$level,
                    suppressed_since_last,
                    $($field)*
                )
            }
            ::std::option::Option::None => {
                $crate::__private::tracing::event!(
                    $crate::__private::tracing::Level::DEBUG,
                    $($field)*
                )
            }
        }
    };
}

/// Picks the throttle a `*_throttled!` line uses: the place's own window,
/// a keyed one's window for `key`, or the place's own window `per` key.
#[doc(hidden)]
#[macro_export]
macro_rules! __throttled {
    ($level:ident, every = $interval:expr, key = $throttle:expr => $key:expr, $($field:tt)*) => {
        $crate::event_throttled!(($throttle).admit($key, $interval), $level, $($field)*)
    };
    ($level:ident, every = $interval:expr, per = $key:expr, $($field:tt)*) => {{
        static THROTTLE: $crate::__private::PlaceThrottle =
            $crate::__private::PlaceThrottle::new(::std::default::Default::default);
        $crate::event_throttled!(
            THROTTLE.admit($crate::__private::key_of(&$key), $interval),
            $level,
            $($field)*
        )
    }};
    ($level:ident, every = $interval:expr, $($field:tt)*) => {{
        static THROTTLE: $crate::Throttle = $crate::Throttle::new();
        $crate::event_throttled!(THROTTLE.admit($interval), $level, $($field)*)
    }};
}

/// An ERROR line at most once per window; see the crate docs.
#[macro_export]
macro_rules! error_throttled {
    ($($rest:tt)*) => { $crate::__throttled!(ERROR, $($rest)*) };
}

/// A WARN line at most once per window; see the crate docs.
#[macro_export]
macro_rules! warn_throttled {
    ($($rest:tt)*) => { $crate::__throttled!(WARN, $($rest)*) };
}

/// An INFO line at most once per window; see the crate docs.
#[macro_export]
macro_rules! info_throttled {
    ($($rest:tt)*) => { $crate::__throttled!(INFO, $($rest)*) };
}

/// A line at `level` at most once per window, with the held-back lines
/// dropped rather than written at DEBUG: for DEBUG and TRACE lines, and for
/// a level held in a constant.
#[macro_export]
macro_rules! log_throttled {
    (level = $level:expr, every = $interval:expr, key = $throttle:expr => $key:expr, $($field:tt)*) => {
        if let ::std::option::Option::Some(suppressed_since_last) =
            ($throttle).admit($key, $interval)
        {
            $crate::__private::tracing::event!($level, suppressed_since_last, $($field)*)
        }
    };
    (level = $level:expr, every = $interval:expr, per = $key:expr, $($field:tt)*) => {{
        static THROTTLE: $crate::__private::PlaceThrottle =
            $crate::__private::PlaceThrottle::new(::std::default::Default::default);
        if let ::std::option::Option::Some(suppressed_since_last) =
            THROTTLE.admit($crate::__private::key_of(&$key), $interval)
        {
            $crate::__private::tracing::event!($level, suppressed_since_last, $($field)*)
        }
    }};
    (level = $level:expr, every = $interval:expr, $($field:tt)*) => {{
        static THROTTLE: $crate::Throttle = $crate::Throttle::new();
        if let ::std::option::Option::Some(suppressed_since_last) = THROTTLE.admit($interval) {
            $crate::__private::tracing::event!($level, suppressed_since_last, $($field)*)
        }
    }};
}

/// A DEBUG line at most once per window; the rest are dropped.
#[macro_export]
macro_rules! debug_throttled {
    ($($rest:tt)*) => {
        $crate::log_throttled!(level = $crate::__private::tracing::Level::DEBUG, $($rest)*)
    };
}

/// A TRACE line at most once per window; the rest are dropped.
#[macro_export]
macro_rules! trace_throttled {
    ($($rest:tt)*) => {
        $crate::log_throttled!(level = $crate::__private::tracing::Level::TRACE, $($rest)*)
    };
}

#[cfg(test)]
mod tests;
