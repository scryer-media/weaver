// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-03.

macro_rules! non_zero_const {
    ($v:expr) => {
        const {
            match std::num::NonZero::new($v) {
                Some(v) => v,
                None => unreachable!(),
            }
        }
    };
}

macro_rules! log_every_ms_if_changed {
    ($dur:expr, $level:expr, $name:expr, $obj:expr, $calc:expr, $maybe_change:expr) => {
        crate::utils::run_before_and_after_if_changed($obj, $calc, $maybe_change, |_, before, after| {
            weaver_log_throttle::log_throttled!(
                level = $level,
                every = ::std::time::Duration::from_millis($dur),
                before = ?before,
                after = ?after,
                "{} changed",
                $name
            );
        });
    };
}

macro_rules! log_if_changed {
    ($level:expr, $name:expr, $obj:expr, $calc:expr, $maybe_change:expr) => {
        crate::utils::run_before_and_after_if_changed($obj, $calc, $maybe_change, |_, before, after| {
            tracing::event!($level, before=?before, after=?after, "{} changed", $name);
        });
    };
}

// Create a mock header that can be used to compare with others
#[cfg(test)]
macro_rules! cmphead {
    // Recursive case - multiple fields
    ($htype:expr, $($rest_name:ident=$rest_value:expr),+) => {
        crate::test_util::cmphead::CmpUtpHeader {
            htype: $htype,
            $($rest_name: Some($rest_value.into())),+,
            ..Default::default()
        }
    };
}

macro_rules! try_shrink_or_neg {
    ($v:expr) => {
        $v.try_into().unwrap_or(-1)
    };
}
