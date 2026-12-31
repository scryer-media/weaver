// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Compiles the regular expressions of the rules before any of them runs.
//!
//! Regorus compiles an expression where a rule first matches against it and
//! keeps the result in one cache for the whole process.

use std::collections::BTreeSet;
use std::sync::Mutex;

use regorus::Value;
use regorus::cache::{self, Config};

use crate::compile;

/// Compiles the expression that is the input and leaves it in the cache.
const COMPILE: &str = "regex.is_valid(input)";

/// The largest capacity asked for so far. The cache is shared by every
/// engine, so building a small one must not shrink it under a larger one.
static LARGEST: Mutex<usize> = Mutex::new(0);

/// How many compiled expressions the cache may hold for this many. It holds
/// only those that were compiled: a capacity that is not used costs nothing.
fn capacity(patterns: usize) -> usize {
    patterns
        .max(Config::default().regex)
        .min(Config::MAX_CAPACITY)
}

/// Makes room for these expressions and compiles them.
pub(crate) fn compile_all(patterns: &BTreeSet<String>) {
    if patterns.is_empty() {
        return;
    }
    let capacity = capacity(patterns.len());
    {
        let mut largest = LARGEST
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *largest = capacity.max(*largest);
        cache::configure(Config {
            regex: *largest,
            ..Config::default()
        });
    }
    let mut engine = compile::engine();
    for pattern in patterns.iter().take(capacity) {
        engine.set_input(Value::from(pattern.as_str()));
        // One that does not compile is not kept, and the rule that uses it
        // fails when it runs.
        let _ = engine.eval_bool_query(COMPILE.to_owned(), false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cache_has_room_for_every_pattern() {
        assert_eq!(capacity(0), 256);
        assert_eq!(capacity(256), 256);
        assert_eq!(capacity(257), 257);
        assert_eq!(capacity(5000), 5000);
        assert_eq!(capacity(usize::MAX), Config::MAX_CAPACITY);
    }
}
