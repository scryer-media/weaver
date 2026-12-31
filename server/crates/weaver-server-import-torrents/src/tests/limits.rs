// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{parse_single, parse_with, single_file_info, v1_resume};
use super::writer::{Ben, text};
use crate::{Ratio, ShareLimit, ShareLimitAction, ShareLimitsMode};

#[test]
fn a_ratio_limit_is_thousandths_or_text() {
    let of = |thousandths| ShareLimit::Value(Ratio { thousandths });
    let limits = [
        (Ben::Int(-2000), ShareLimit::UseGlobal),
        (Ben::Int(-1000), ShareLimit::Unlimited),
        (Ben::Int(-3000), ShareLimit::Unlimited),
        (Ben::Int(0), of(0)),
        (Ben::Int(2500), of(2500)),
        (text(""), ShareLimit::UseGlobal),
        (text("-2"), ShareLimit::UseGlobal),
        (text("-1"), ShareLimit::Unlimited),
        (text("1.75"), of(1750)),
    ];
    for (saved, limit) in limits {
        assert_eq!(
            parse_with("qBt-ratioLimit", saved).unwrap().ratio_limit,
            limit
        );
    }
}

#[test]
fn a_time_limit_is_minutes() {
    let limits = [
        (-2, ShareLimit::UseGlobal),
        (-1, ShareLimit::Unlimited),
        (-3, ShareLimit::Unlimited),
        (0, ShareLimit::Value(0)),
        (1440, ShareLimit::Value(1440)),
    ];
    for (saved, limit) in limits {
        let read = parse_with("qBt-seedingTimeLimit", Ben::Int(saved)).unwrap();
        assert_eq!(read.seeding_time_limit, limit);
        assert_eq!(read.inactive_seeding_time_limit, ShareLimit::UseGlobal);
        let read = parse_with("qBt-inactiveSeedingTimeLimit", Ben::Int(saved)).unwrap();
        assert_eq!(read.inactive_seeding_time_limit, limit);
        assert_eq!(read.seeding_time_limit, ShareLimit::UseGlobal);
    }
}

#[test]
fn limits_not_saved_are_the_global_ones() {
    let read = parse_single(&v1_resume(&single_file_info())).unwrap();
    assert_eq!(read.ratio_limit, ShareLimit::UseGlobal);
    assert_eq!(read.seeding_time_limit, ShareLimit::UseGlobal);
    assert_eq!(read.inactive_seeding_time_limit, ShareLimit::UseGlobal);
    assert_eq!(read.share_limit_action, ShareLimitAction::UseGlobal);
    assert_eq!(read.share_limits_mode, ShareLimitsMode::UseGlobal);
    assert_eq!(read.upload_limit, None);
    assert_eq!(read.download_limit, None);
}

#[test]
fn each_share_limit_action_is_read_by_its_name() {
    let actions = [
        ("Default", ShareLimitAction::UseGlobal),
        ("Stop", ShareLimitAction::Stop),
        ("Remove", ShareLimitAction::Remove),
        ("RemoveWithContent", ShareLimitAction::RemoveWithContent),
        ("EnableSuperSeeding", ShareLimitAction::EnableSuperSeeding),
        ("Celebrate", ShareLimitAction::Unknown),
    ];
    for (saved, action) in actions {
        let read = parse_with("qBt-shareLimitAction", text(saved)).unwrap();
        assert_eq!(read.share_limit_action, action);
    }
}

#[test]
fn each_share_limits_mode_is_read_by_its_name() {
    let modes = [
        ("Default", ShareLimitsMode::UseGlobal),
        ("MatchAny", ShareLimitsMode::Any),
        ("MatchAll", ShareLimitsMode::All),
        ("MatchSome", ShareLimitsMode::Unknown),
    ];
    for (saved, mode) in modes {
        let read = parse_with("qBt-shareLimitsMode", text(saved)).unwrap();
        assert_eq!(read.share_limits_mode, mode);
    }
}

#[test]
fn a_speed_limit_is_bytes_per_second_and_none_is_unlimited() {
    let limits = [
        (-1, None),
        (0, None),
        (i64::from(i32::MAX), None),
        (1, Some(1)),
        (5_242_880, Some(5_242_880)),
    ];
    for (saved, limit) in limits {
        let read = parse_with("upload_rate_limit", Ben::Int(saved)).unwrap();
        assert_eq!((read.upload_limit, read.download_limit), (limit, None));
        let read = parse_with("download_rate_limit", Ben::Int(saved)).unwrap();
        assert_eq!((read.upload_limit, read.download_limit), (None, limit));
    }
}

#[test]
fn a_total_below_zero_is_none_and_a_time_of_zero_is_never() {
    let saved = v1_resume(&single_file_info())
        .with("total_uploaded", Ben::Int(-5))
        .with("added_time", Ben::Int(0))
        .with("completed_time", Ben::Int(-1));
    let read = parse_single(&saved).unwrap();
    assert_eq!(read.total_uploaded, 0);
    assert_eq!(read.added_time, None);
    assert_eq!(read.completed_time, None);
}
