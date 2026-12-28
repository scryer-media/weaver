// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The placeholder a text names a secret with: `{secret:` and what names it,
// up to the next `}`, with no brace between. A text the operator reads or
// writes names a secret by its name, a stored one by its id, and no text
// holds both.

use crate::reference::SecretId;

pub const OPEN: &str = "{secret:";

// What a doubled brace is in the text around a placeholder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BraceRule {
    // One brace, written as it is: a webhook's address and body.
    DoubledAreLiteral,
    // Two braces: a header's value, and all of a search source.
    Plain,
}

// A placeholder that names no stored secret, and where it opens, in bytes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no secret has the name at {offset}")]
pub struct UnknownSecret {
    pub name: String,
    pub offset: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Piece<'t> {
    Text(&'t str),
    // What stands between `{secret:` and `}`, as written.
    Secret { named: &'t str, offset: usize },
}

// A text cut at its placeholders. One that is not closed, or that names
// nothing, is text.
pub struct Pieces<'t> {
    text: &'t str,
    at: usize,
    rule: BraceRule,
}

pub fn pieces(text: &str, rule: BraceRule) -> Pieces<'_> {
    Pieces { text, at: 0, rule }
}

// What `rest`, which starts with a placeholder, names, if it is one.
pub fn named(rest: &str) -> Option<&str> {
    let inside = rest.strip_prefix(OPEN)?;
    let end = inside.find(['{', '}'])?;
    (end > 0 && inside[end..].starts_with('}')).then(|| &inside[..end])
}

impl<'t> Iterator for Pieces<'t> {
    type Item = Piece<'t>;

    fn next(&mut self) -> Option<Piece<'t>> {
        let start = self.at;
        let rest = &self.text[start..];
        if rest.is_empty() {
            return None;
        }
        let mut read = 0;
        while let Some(brace) = rest[read..].find(['{', '}']) {
            let at = read + brace;
            let from = &rest[at..];
            let doubled = from.starts_with("{{") || from.starts_with("}}");
            if self.rule == BraceRule::DoubledAreLiteral && doubled {
                read = at + 2;
                continue;
            }
            let Some(named) = named(from) else {
                read = at + 1;
                continue;
            };
            if at > 0 {
                self.at = start + at;
                return Some(Piece::Text(&rest[..at]));
            }
            self.at = start + OPEN.len() + named.len() + 1;
            return Some(Piece::Secret {
                named,
                offset: start,
            });
        }
        self.at = self.text.len();
        Some(Piece::Text(rest))
    }
}

// The names a text of the operator's asks for, as written but for the space
// around them.
pub fn names(text: &str, rule: BraceRule) -> impl Iterator<Item = &str> {
    pieces(text, rule).filter_map(|piece| match piece {
        Piece::Text(_) => None,
        Piece::Secret { named, .. } => Some(named.trim()),
    })
}

// The secrets a stored text links, in the order it does.
pub fn ids(text: &str, rule: BraceRule) -> impl Iterator<Item = SecretId> + '_ {
    pieces(text, rule).filter_map(|piece| match piece {
        Piece::Text(_) => None,
        Piece::Secret { named, .. } => Some(SecretId::new(named)),
    })
}

// A text of the operator's as it is stored, and the secrets it links, each
// once.
pub fn to_stored(
    text: &str,
    rule: BraceRule,
    id_of: &dyn Fn(&str) -> Option<SecretId>,
) -> Result<(String, Vec<SecretId>), UnknownSecret> {
    let mut stored = String::with_capacity(text.len());
    let mut linked = Vec::new();
    for piece in pieces(text, rule) {
        match piece {
            Piece::Text(text) => stored.push_str(text),
            Piece::Secret { named, offset } => {
                let name = named.trim();
                let id = id_of(name).ok_or_else(|| UnknownSecret {
                    name: name.to_owned(),
                    offset,
                })?;
                push(&mut stored, id.as_str());
                if !linked.contains(&id) {
                    linked.push(id);
                }
            }
        }
    }
    Ok((stored, linked))
}

// A stored text as the operator edits it. An id that has no secret stays as
// it is, and so does one whose name holds a brace: no placeholder can.
pub fn to_shown(
    text: &str,
    rule: BraceRule,
    name_of: &dyn Fn(&SecretId) -> Option<String>,
) -> String {
    let mut shown = String::with_capacity(text.len());
    for piece in pieces(text, rule) {
        match piece {
            Piece::Text(text) => shown.push_str(text),
            Piece::Secret { named, .. } => {
                match name_of(&SecretId::new(named)).filter(|name| !name.contains(['{', '}'])) {
                    Some(name) => push(&mut shown, &name),
                    None => push(&mut shown, named),
                }
            }
        }
    }
    shown
}

fn push(text: &mut String, named: &str) {
    text.push_str(OPEN);
    text.push_str(named);
    text.push('}');
}

// Where the byte at `offset` of `stored` is in `written`, the text it was
// made from: a placeholder's own bytes are at its start.
pub fn written_offset(written: &str, stored: &str, rule: BraceRule, offset: usize) -> usize {
    let (mut before, mut read) = (0, 0);
    for (written, stored) in pieces(written, rule).zip(pieces(stored, rule)) {
        let (length, kept) = match (written, stored) {
            (Piece::Text(written), Piece::Text(stored)) => (written.len(), stored.len()),
            (Piece::Secret { named: written, .. }, Piece::Secret { named: stored, .. }) => {
                let whole = |named: &str| OPEN.len() + named.len() + 1;
                if offset < read + whole(stored) {
                    return before;
                }
                (whole(written), whole(stored))
            }
            // Not made from it.
            (Piece::Text(_), Piece::Secret { .. }) | (Piece::Secret { .. }, Piece::Text(_)) => {
                return offset;
            }
        };
        if offset < read + kept {
            break;
        }
        before += length;
        read += kept;
    }
    before + offset.saturating_sub(read)
}

// A stored text with each placeholder replaced by the value it links. What a
// value holds is not read again. The first secret without a value fails it.
pub fn filled<'v>(
    text: &str,
    rule: BraceRule,
    value_of: &dyn Fn(&SecretId) -> Option<&'v str>,
) -> Result<String, SecretId> {
    let mut filled = String::with_capacity(text.len());
    for piece in pieces(text, rule) {
        match piece {
            Piece::Text(text) => filled.push_str(text),
            Piece::Secret { named, .. } => {
                let id = SecretId::new(named);
                match value_of(&id) {
                    Some(value) => filled.push_str(value),
                    None => return Err(id),
                }
            }
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::secret_name_key;

    const SECRETS: [(&str, &str); 3] = [
        ("a1", "Pushover token"),
        ("b2", "a|b:c"),
        ("c3", "brace } in it"),
    ];

    fn id_of(name: &str) -> Option<SecretId> {
        SECRETS
            .iter()
            .find(|(_, known)| secret_name_key(known) == secret_name_key(name))
            .map(|(id, _)| SecretId::new(*id))
    }

    fn name_of(id: &SecretId) -> Option<String> {
        SECRETS
            .iter()
            .find(|(known, _)| *known == id.as_str())
            .map(|(_, name)| (*name).to_owned())
    }

    fn stored(text: &str, rule: BraceRule) -> Result<(String, Vec<SecretId>), UnknownSecret> {
        to_stored(text, rule, &id_of)
    }

    #[test]
    fn a_name_is_stored_as_its_id_and_shown_as_its_name() {
        for rule in [BraceRule::DoubledAreLiteral, BraceRule::Plain] {
            let text = "/x?t={secret: PUSHOVER Token }&u={secret:a|b:c}&v={secret:pushover token}";
            let (kept, linked) = stored(text, rule).unwrap();
            assert_eq!(kept, "/x?t={secret:a1}&u={secret:b2}&v={secret:a1}");
            assert_eq!(linked, [SecretId::new("a1"), SecretId::new("b2")]);
            assert_eq!(
                ids(&kept, rule).collect::<Vec<_>>(),
                ["a1", "b2", "a1"].map(SecretId::new)
            );
            assert_eq!(
                to_shown(&kept, rule, &name_of),
                "/x?t={secret:Pushover token}&u={secret:a|b:c}&v={secret:Pushover token}"
            );
        }
    }

    #[test]
    fn a_renamed_secret_is_shown_under_its_new_name() {
        let (kept, _) = stored("{secret:Pushover token}", BraceRule::Plain).unwrap();
        let renamed = |id: &SecretId| (id.as_str() == "a1").then(|| "Phone".to_owned());
        assert_eq!(
            to_shown(&kept, BraceRule::Plain, &renamed),
            "{secret:Phone}"
        );
    }

    #[test]
    fn one_with_no_secret_or_no_writable_name_is_shown_as_stored() {
        for text in ["{secret:gone}", "{secret:c3}"] {
            assert_eq!(to_shown(text, BraceRule::Plain, &name_of), text);
        }
    }

    #[test]
    fn a_doubled_brace_is_literal_only_where_the_rule_says() {
        let text = "{{secret:a|b:c}}";
        assert_eq!(
            stored(text, BraceRule::DoubledAreLiteral).unwrap(),
            (text.to_owned(), vec![])
        );
        assert_eq!(
            stored(text, BraceRule::Plain).unwrap(),
            ("{{secret:b2}}".to_owned(), vec![SecretId::new("b2")])
        );
        assert_eq!(
            stored("{{{secret:a|b:c}}}", BraceRule::DoubledAreLiteral)
                .unwrap()
                .0,
            "{{{secret:b2}}}"
        );
    }

    #[test]
    fn what_is_not_a_whole_placeholder_is_text() {
        for text in [
            "{secret:pushover token",
            "{secret:}",
            "{secret:a{b}",
            "{secret}",
            "{ secret:a|b:c}",
            "secret:a|b:c}",
        ] {
            for rule in [BraceRule::DoubledAreLiteral, BraceRule::Plain] {
                assert_eq!(stored(text, rule).unwrap(), (text.to_owned(), vec![]));
            }
        }
    }

    #[test]
    fn an_unknown_name_says_which_and_where() {
        assert_eq!(
            stored("ab {secret: Nobody }", BraceRule::Plain),
            Err(UnknownSecret {
                name: "Nobody".into(),
                offset: 3
            })
        );
        // An id is not a name.
        assert!(stored("{secret:a1}", BraceRule::Plain).is_err());
    }

    #[test]
    fn a_place_in_the_stored_text_is_found_in_the_one_written() {
        let rule = BraceRule::DoubledAreLiteral;
        let written = "a{secret:Pushover token}b{nope}";
        let (kept, _) = stored(written, rule).unwrap();
        for (mark, of) in [
            ("a", "a"),
            ("{secret", "{secret"),
            ("b{", "b{"),
            ("{n", "{n"),
        ] {
            let at = kept.find(mark).unwrap();
            assert_eq!(
                written_offset(written, &kept, rule, at),
                written.find(of).unwrap(),
                "{mark}"
            );
        }
        assert_eq!(
            written_offset(written, &kept, rule, kept.len()),
            written.len()
        );
    }

    #[test]
    fn a_value_is_put_in_and_never_read_as_a_placeholder() {
        let value_of = |id: &SecretId| (id.as_str() == "a1").then_some("{secret:b2}");
        assert_eq!(
            filled("x{secret:a1}y", BraceRule::Plain, &value_of),
            Ok("x{secret:b2}y".to_owned())
        );
        assert_eq!(
            filled("{secret:a1}{secret:b2}", BraceRule::Plain, &value_of),
            Err(SecretId::new("b2"))
        );
    }
}
