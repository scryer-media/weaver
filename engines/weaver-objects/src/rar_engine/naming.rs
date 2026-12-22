// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How a RAR set numbers its volumes in their names: `name.part1.rar`,
// `name.part2.rar`, … counted from one, or the old `name.rar`, `name.r00`,
// … `name.r99`, then `name.s00` … `name.s99`, `name.t00` and on, a hundred
// to a letter, through `name.z99`, as RAR counts them on. Case never
// matters. A split zip names its parts `name.z01`, `name.z02`, … too: by
// name alone a `.zNN` is either, and what tells them apart is the part's
// front, RAR's signature or the zip's, and which set its stem is. A RAR set
// is claimed by its signature, so a zip part never joins one.

use std::ops::RangeInclusive;

use crate::engine::SetName;

// The letters the old numbering runs through: nine hundred volumes after
// the `.rar`.
const OLD_LETTERS: RangeInclusive<u8> = b'r'..=b'z';

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
enum Scheme {
    Part,
    Old,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VolumeName {
    stem: String,
    scheme: Scheme,
    // The volume this name is, counted from zero.
    index: u32,
}

// The numbering a name is in: what `same_set` compares, as a key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SetKey {
    stem: String,
    scheme: Scheme,
}

impl VolumeName {
    pub(crate) fn set_key(&self) -> SetKey {
        SetKey {
            stem: self.stem.clone(),
            scheme: self.scheme,
        }
    }
}

impl SetName for VolumeName {
    fn index(&self) -> u32 {
        self.index
    }

    fn same_set(&self, other: &VolumeName) -> bool {
        self.stem == other.stem && self.scheme == other.scheme
    }

    // A RAR volume's name never says it is the last: the next is named in
    // the same numbering, as unrar names the volume it opens next.
    fn after(&self) -> Option<u32> {
        self.index.checked_add(1)
    }
}

pub(crate) fn parse(name: &str) -> Option<VolumeName> {
    let lower = name.to_ascii_lowercase();
    // The last four bytes are read as an extension, which must not split a
    // character.
    if lower.len() >= 4 && !lower.is_char_boundary(lower.len() - 4) {
        return None;
    }
    let index = parse_rar_volume(&lower)?;
    let (stem, scheme) = match lower.strip_suffix(".rar") {
        Some(stem) => match stem.rfind(".part") {
            Some(part_pos) if stem[part_pos + 5..].parse::<u32>().is_ok() => {
                (&stem[..part_pos], Scheme::Part)
            }
            _ => (stem, Scheme::Old),
        },
        None => (&lower[..lower.len() - 4], Scheme::Old),
    };
    Some(VolumeName {
        stem: stem.to_owned(),
        scheme,
        index,
    })
}

fn parse_rar_volume(lower: &str) -> Option<u32> {
    if let Some(stem) = lower.strip_suffix(".rar") {
        if let Some(part_pos) = stem.rfind(".part") {
            let num_str = &stem[part_pos + 5..];
            if let Ok(n) = num_str.parse::<u32>() {
                return Some(n.saturating_sub(1));
            }
        }
        return Some(0);
    }
    if lower.len() >= 4 {
        let ext = &lower.as_bytes()[lower.len() - 4..];
        if ext[0] == b'.'
            && OLD_LETTERS.contains(&ext[1])
            && ext[2..].iter().all(u8::is_ascii_digit)
            && let Ok(n) = lower[lower.len() - 2..].parse::<u32>()
        {
            return Some(u32::from(ext[1] - OLD_LETTERS.start()) * 100 + n + 1);
        }
    }
    None
}

impl VolumeName {
    // The set's name, lower-cased, without its numbering.
    pub(crate) fn stem(&self) -> &str {
        &self.stem
    }
}

// The name volume `index` has in the set `reference` is a volume of, in the
// reference's own numbering, width and case.
pub(crate) fn sibling(reference: &str, index: u32) -> Option<String> {
    let parsed = parse(reference)?;
    let base = reference.get(..reference.len() - 4)?;
    match parsed.scheme {
        Scheme::Part => {
            let digits = base.len() - base.rfind(|ch: char| !ch.is_ascii_digit())? - 1;
            let width = digits;
            Some(format!(
                "{}{:0width$}{}",
                &base[..base.len() - digits],
                index + 1,
                &reference[base.len()..]
            ))
        }
        Scheme::Old if index == 0 => Some(format!("{base}.rar")),
        // `parse` reads two digits after the letter, a hundred names to each
        // letter it numbers.
        Scheme::Old => {
            let letter = u32::from(*OLD_LETTERS.start()) + (index - 1) / 100;
            let letter = u8::try_from(letter)
                .ok()
                .filter(|letter| OLD_LETTERS.contains(letter))?;
            Some(format!("{base}.{}{:02}", letter as char, (index - 1) % 100))
        }
    }
}

// The set a recovery volume's name covers, as far as the name alone says:
// `name.part1.rev` covers the volumes of `name`, and an old-numbered set's
// `name1.rev` does too, its number written straight after the set's name.
// RAR 3.0 named them `name5_3_1.rev` (see `old_style`). Where the set's own
// name ends in digits the name alone cannot tell, so `covers` settles it
// against the data volumes' names.
pub(crate) fn recovery_stem(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".rev")?;
    let stem = match (old_style(stem), stem.rfind(".part")) {
        (Some(set), _) => set.trim_suffix(".part"),
        (None, Some(at)) if stem[at + 5..].parse::<u32>().is_ok() => &stem[..at],
        _ => stem.trim_end_matches(|ch: char| ch.is_ascii_digit()),
    };
    (!stem.is_empty()).then(|| stem.to_owned())
}

// Whether the recovery volume `name` is one of the set called `stem`: the
// set's name, then `.part` and a number, or the number alone, or RAR 3.0's
// three numbers, straight after the name or after an underscore.
pub(crate) fn recovery_covers(name: &str, stem: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let Some(rest) = lower
        .strip_suffix(".rev")
        .and_then(|whole| whole.strip_prefix(stem))
    else {
        return false;
    };
    let number = rest.trim_prefix(".part");
    let numbered = !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit());
    numbered || Rar30Rev::of(number.trim_prefix("_")).is_some()
}

// What a RAR 3.0 recovery volume's name states, which nothing in the volume
// does: the set's data volumes, its recovery volumes, and this one's place
// among them, counted from one. Each is 1 to 255, with `data + recovery` and
// `data + position - 1` at most 255, as RAR reads them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Rar30Rev {
    pub(crate) data: u32,
    pub(crate) recovery: u32,
    pub(crate) position: u32,
}

impl Rar30Rev {
    // `<data>_<recovery>_<position>`, and nothing else.
    fn of(numbers: &str) -> Option<Self> {
        let mut parts = numbers.split('_');
        let stated = Self {
            data: rev_count(parts.next()?)?,
            recovery: rev_count(parts.next()?)?,
            position: rev_count(parts.next()?)?,
        };
        let fits = stated.data + stated.recovery <= 255 && stated.data + stated.position - 1 <= 255;
        (parts.next().is_none() && fits).then_some(stated)
    }
}

// What the recovery volume `name` of the set called `stem` states, when it
// is named as RAR 3.0 named them. The set's name says where the data count
// starts: `b713_2_1.rev` counts 13 volumes of `b7`, and 3 of `b71`.
pub(crate) fn rar30_rev(name: &str, stem: &str) -> Option<Rar30Rev> {
    let lower = name.to_ascii_lowercase();
    let rest = lower.strip_suffix(".rev")?.strip_prefix(stem)?;
    Rar30Rev::of(rest.trim_prefix(".part").trim_prefix("_"))
}

// A RAR 3.0 recovery volume's name ends, before `.rev`, in three numbers:
// `<data>_<recovery>_<position>` (`Rar30Rev`). The data count is the digits
// straight before the second-to-last underscore. What comes before those
// digits is returned: the set's name, with any underscore it ends in. `None`
// when the name is not of that form.
fn old_style(stem: &str) -> Option<&str> {
    let head = stem.rsplitn(3, '_').nth(2)?;
    let at = head.trim_end_matches(|ch: char| ch.is_ascii_digit()).len();
    Rar30Rev::of(&stem[at..]).map(|_| &head[..at])
}

// Whether `name` is one RAR 3.0 gives a recovery volume of some set. The
// name alone does not say where the set's own name ends (`rar30_rev`), so
// each place it could end is tried: `b713_2_1.rev` fits `b7` and `b71`.
pub(crate) fn rar30_named(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let Some(stem) = lower.strip_suffix(".rev") else {
        return false;
    };
    let Some(head) = stem.rsplitn(3, '_').nth(2) else {
        return false;
    };
    let digits = head.trim_end_matches(|ch: char| ch.is_ascii_digit()).len();
    (digits.max(1)..head.len()).any(|at| Rar30Rev::of(&stem[at..]).is_some())
}

fn rev_count(digits: &str) -> Option<u32> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits
        .parse::<u32>()
        .ok()
        .filter(|count| (1..=255).contains(count))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sibling_keeps_the_numbering_width_and_case() {
        assert_eq!(
            sibling("Archive.part1.rar", 1).as_deref(),
            Some("Archive.part2.rar")
        );
        assert_eq!(sibling("a.part01.RAR", 9).as_deref(), Some("a.part10.RAR"));
        assert_eq!(sibling("a.r00", 0).as_deref(), Some("a.rar"));
        assert_eq!(sibling("a.rar", 1).as_deref(), Some("a.r00"));
        for name in [
            "a.part3.rar",
            "a.r05",
            "a.rar",
            "a.r99",
            "a.s00",
            "a.y99",
            "a.z00",
            "a.z99",
        ] {
            let index = parse(name).unwrap().index();
            assert_eq!(sibling(name, index).as_deref(), Some(name));
        }
    }

    #[test]
    fn the_old_numbering_runs_a_hundred_to_a_letter_from_r() {
        for (name, index) in [
            ("a.rar", 0),
            ("a.r00", 1),
            ("a.r99", 100),
            ("a.s00", 101),
            ("A.S01", 102),
            ("a.s99", 200),
            ("a.t00", 201),
            ("a.y99", 800),
            ("a.z00", 801),
            ("a.Z01", 802),
            ("a.z99", 900),
        ] {
            assert_eq!(parse(name).unwrap().index(), index, "{name}");
            assert_eq!(
                sibling("a.rar", index).as_deref(),
                Some(name.to_ascii_lowercase().as_str())
            );
        }
        assert_eq!(sibling("a.rar", 901), None);
        assert_eq!(parse("a.q00"), None);
        assert_eq!(parse("a.z1"), None);
        assert_eq!(parse("a.z100"), None);
        assert_eq!(parse("a.r+1"), None);
        assert_eq!(parse("a.zip"), None);
        assert!(parse("a.s00").unwrap().same_set(&parse("a.r00").unwrap()));
    }

    #[test]
    fn a_recovery_volume_names_its_set() {
        assert_eq!(
            recovery_stem("Archive.part1.rev").as_deref(),
            Some("archive")
        );
        assert_eq!(recovery_stem("archive1.rev").as_deref(), Some("archive"));
        assert_eq!(recovery_stem("archive.rev").as_deref(), Some("archive"));
        assert_eq!(recovery_stem("archive.rar"), None);
        assert!(recovery_covers("Archive.part1.rev", "archive"));
        assert!(recovery_covers("archive1.rev", "archive"));
        assert!(recovery_covers("set21.rev", "set2"));
        assert!(recovery_covers("set21.rev", "set"));
        assert!(!recovery_covers("archive.rev", "archive"));
        assert!(!recovery_covers("archive1.rev", "archive1"));
        assert!(!recovery_covers("other1.rev", "archive"));
    }

    // The set's own name says where a RAR 3.0 name's data count starts.
    #[test]
    fn a_rar_3_0_recovery_name_states_its_counts_and_place() {
        let of =
            |name, stem| rar30_rev(name, stem).map(|rev| (rev.data, rev.recovery, rev.position));
        assert_eq!(of("lantern5_3_1.rev", "lantern"), Some((5, 3, 1)));
        assert_eq!(of("Lantern_5_3_1.REV", "lantern"), Some((5, 3, 1)));
        assert_eq!(of("lantern.part5_3_1.rev", "lantern"), Some((5, 3, 1)));
        assert_eq!(of("b713_02_01.rev", "b7"), Some((13, 2, 1)));
        assert_eq!(of("b713_02_01.rev", "b71"), Some((3, 2, 1)));
        // A place past the set's count is stated all the same.
        assert_eq!(of("lantern5_1_2.rev", "lantern"), Some((5, 1, 2)));
        for other in [
            "lantern5_3.rev",
            "lantern5_3_1_1.rev",
            "lantern0_3_1.rev",
            "lantern5_3_0.rev",
            "lantern200_56_1.rev",
            "lantern200_1_57.rev",
            "lantern.part1.rev",
            "other5_3_1.rev",
            "lantern5_3_1.rar",
        ] {
            assert_eq!(of(other, "lantern"), None, "{other}");
        }
        assert_eq!(
            parse("archive.part2.rar").unwrap().stem(),
            parse("archive.r00").unwrap().stem()
        );
    }

    #[test]
    fn a_rar_3_0_name_is_told_wherever_the_sets_own_name_may_end() {
        for name in ["b713_02_01.rev", "Arc5_3_1.REV", "arc.part4_2_1.rev"] {
            assert!(rar30_named(name), "{name}");
        }
        for name in [
            "arc.part1.rev",
            "arc3_1.rev",
            "arc0_3_1.rev",
            "arc200_100_1.rev",
            "arc_3_1.rev",
            "5_3_1.rev",
            "arc5_3_1.rar",
        ] {
            assert!(!rar30_named(name), "{name}");
        }
    }

    // RAR 3.0 wrote `<set><data>_<recovery>_<position>.rev`.
    #[test]
    fn a_rar_3_0_recovery_volume_names_its_set_by_three_numbers() {
        assert_eq!(recovery_stem("Arc5_3_1.rev").as_deref(), Some("arc"));
        assert_eq!(recovery_stem("arc5_3_3.rev").as_deref(), Some("arc"));
        assert_eq!(recovery_stem("arc_5_3_1.rev").as_deref(), Some("arc_"));
        assert_eq!(recovery_stem("arc.part5_3_1.rev").as_deref(), Some("arc"));
        assert!(recovery_covers("Arc5_3_1.rev", "arc"));
        assert!(recovery_covers("arc_5_3_1.rev", "arc"));
        assert!(recovery_covers("arc_5_3_1.rev", "arc_"));
        assert!(recovery_covers("arc.part5_3_1.rev", "arc"));
        assert!(!recovery_covers("arc5_3_1.rev", "ar"));
        assert!(!recovery_covers("arc__5_3_1.rev", "arc"));
        assert!(!recovery_covers("arcx5_3_1.rev", "arc"));
        assert!(!recovery_covers("arc5_3.rev", "arc"));
        assert!(!recovery_covers("arc5_3_1_.rev", "arc"));
    }

    // Each number is 1 to 255, `data + recovery` and `data + position - 1`
    // at most 255.
    #[test]
    fn a_rar_3_0_recovery_name_holds_to_the_limits_rar_reads() {
        for good in [
            "a1_1_1.rev",
            "a250_5_6.rev",
            "a1_254_255.rev",
            "a005_3_1.rev",
        ] {
            assert!(recovery_covers(good, "a"), "{good}");
        }
        for bad in [
            "a0_3_1.rev",
            "a5_0_1.rev",
            "a5_3_0.rev",
            "a256_1_1.rev",
            "a200_60_1.rev",
            "a250_5_7.rev",
            "a5_3_99999999999.rev",
        ] {
            assert!(!recovery_covers(bad, "a"), "{bad}");
        }
        // Out of range, the name is no RAR 3.0 one; it is read as the newer
        // scheme, whose number is the digits at its end.
        assert_eq!(recovery_stem("a0_3_1.rev").as_deref(), Some("a0_3_"));
    }

    // A set whose own name ends in digits or underscores keeps them: only
    // the three numbers are the recovery volume's. Where the digits before
    // the first number could be the set's, the data volumes' names settle
    // it, as they do for the newer scheme.
    #[test]
    fn a_rar_3_0_recovery_name_takes_nothing_of_the_set_name() {
        assert!(recovery_covers("show25_3_1.rev", "show2"));
        assert!(recovery_covers("show25_3_1.rev", "show"));
        assert!(!recovery_covers("show25_3_1.rev", "show25"));
        assert!(recovery_covers("show_2019_5_3_1.rev", "show_2019"));
        assert!(recovery_covers("show_2019_5_3_1.rev", "show_2019_"));
        assert!(!recovery_covers("show_2019_5_3_1.rev", "show_"));
        assert_eq!(
            recovery_stem("show_2019_5_3_1.rev").as_deref(),
            Some("show_2019_")
        );
        assert!(recovery_covers("set__5_3_1.rev", "set_"));
        assert!(!recovery_covers("set__5_3_1.rev", "set"));
        // The newer scheme of a set named like the three numbers' tail is
        // still the newer scheme.
        assert!(recovery_covers("show_1_20191.rev", "show_1_2019"));
        assert_eq!(
            recovery_stem("show_2019_1.rev").as_deref(),
            Some("show_2019_")
        );
    }
}
