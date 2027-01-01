// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The builtins a rule may call.
//!
//! Each takes time and memory in line with the size of its arguments and
//! reads nothing else. One that pads or repeats to a length the rule names,
//! that decodes, or that reads the clock or a random source is not here.

/// Its first argument is a regular expression.
const REGEX_MATCH: &str = "regex.match";

const ALLOWED: &[&str] = &[
    "abs",
    "array.concat",
    "array.reverse",
    "array.slice",
    "ceil",
    "concat",
    "contains",
    "count",
    "endswith",
    "floor",
    "format_int",
    "indexof",
    "intersection",
    "is_array",
    "is_boolean",
    "is_null",
    "is_number",
    "is_object",
    "is_set",
    "is_string",
    "lower",
    "max",
    "min",
    "object.get",
    "object.keys",
    REGEX_MATCH,
    "replace",
    "round",
    "sort",
    "split",
    "startswith",
    "substring",
    "sum",
    "trim",
    "trim_left",
    "trim_prefix",
    "trim_right",
    "trim_space",
    "trim_suffix",
    "type_name",
    "union",
    "upper",
];

pub(crate) fn is_allowed(name: &str) -> bool {
    ALLOWED.contains(&name)
}

/// Whether the first argument of a builtin is a regular expression.
pub(crate) fn takes_pattern(name: &str) -> bool {
    name == REGEX_MATCH
}

/// How deep a regular expression may nest. Compiling one recurses into it.
const PATTERN_DEPTH: usize = 39;

/// Whether a regular expression nests its groups, classes and repetitions
/// past the bound.
pub(crate) fn pattern_too_deep(pattern: &str) -> bool {
    // Where a pattern may hold comments, a bracket in one closes nothing, so
    // everything that may nest is counted and nothing is taken as closed.
    if allows_comments(pattern) {
        return pattern.matches(['(', '[', '*', '+', '?', '{']).count() > PATTERN_DEPTH;
    }
    // Per open group or class: the deepest item in it, and its last item.
    let mut open = vec![(0_usize, 0_usize)];
    let mut class = 0_usize;
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        let Some((deepest, last)) = open.last_mut() else {
            return true;
        };
        match c {
            '\\' => {
                chars.next();
                *last = 1;
            }
            '[' => {
                class += 1;
                open.push((0, 0));
                chars.next_if_eq(&'^');
                // Right after the opening it is a plain character.
                chars.next_if_eq(&']');
            }
            '(' if class == 0 => {
                open.push((0, 0));
                // The `?` of a group's flags or name repeats nothing.
                chars.next_if_eq(&'?');
            }
            ']' if class > 0 => {
                class -= 1;
                close(&mut open);
            }
            ')' if class == 0 => close(&mut open),
            '*' | '+' | '?' | '{' if class == 0 => {
                *last += 1;
                *deepest = (*deepest).max(*last);
            }
            _ => {
                *last = 1;
                *deepest = (*deepest).max(1);
            }
        }
        let open_items = open.len() - 1;
        if open
            .last()
            .is_some_and(|(deepest, _)| open_items + deepest > PATTERN_DEPTH)
        {
            return true;
        }
    }
    false
}

/// Ends a group or class, which is one level deeper than what it holds.
fn close(open: &mut Vec<(usize, usize)>) {
    if open.len() > 1
        && let Some((inside, _)) = open.pop()
        && let Some((deepest, last)) = open.last_mut()
    {
        *last = inside + 1;
        *deepest = (*deepest).max(*last);
    }
}

/// Whether a pattern may turn on the flag that lets it hold comments.
fn allows_comments(pattern: &str) -> bool {
    pattern.match_indices("(?").any(|(start, opening)| {
        pattern[start + opening.len()..]
            .chars()
            .take_while(|c| c.is_ascii_alphabetic() || *c == '-')
            .any(|flag| flag == 'x')
    })
}

#[cfg(test)]
mod tests {
    use regorus::unstable::BUILTINS;

    use super::*;

    #[test]
    fn every_listed_builtin_exists() {
        for name in ALLOWED {
            assert!(BUILTINS.contains_key(name), "{name}");
        }
        assert!(ALLOWED.is_sorted());
    }

    #[test]
    fn a_pattern_is_bounded_by_how_deep_it_nests() {
        let groups = |n: usize| format!("{}a{}", "(".repeat(n), ")".repeat(n));
        let stars = |n: usize| format!("a{}", "*".repeat(n));
        let classes = |n: usize| format!("{}a{}", "[".repeat(n), "]".repeat(n));
        let both = |n: usize| format!("{}a{}", "(".repeat(n), "*)".repeat(n));
        for (shape, most) in [
            (&groups as &dyn Fn(usize) -> String, PATTERN_DEPTH - 1),
            (&stars, PATTERN_DEPTH - 1),
            (&classes, PATTERN_DEPTH - 1),
            (&both, (PATTERN_DEPTH - 1) / 2),
        ] {
            assert!(!pattern_too_deep(&shape(most)), "{}", shape(most));
            assert!(pattern_too_deep(&shape(most + 1)), "{}", shape(most + 1));
        }
    }

    #[test]
    fn a_long_pattern_that_does_not_nest_is_not_deep() {
        assert!(!pattern_too_deep(&"(a+|[b-d]*)?x{2,3}".repeat(200)));
        assert!(!pattern_too_deep(&r"\(\[\*".repeat(200)));
        assert!(!pattern_too_deep("(?i)^some[ ._-]name$"));
    }

    #[test]
    fn a_bracket_that_closes_nothing_hides_no_depth() {
        assert!(pattern_too_deep(&format!("(?x){}", "(#)\n".repeat(60))));
        assert!(pattern_too_deep(&format!("[]{}", "[".repeat(60))));
    }
}
