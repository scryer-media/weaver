// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Takes a connection's own login out of what its server said. A server may
// repeat the name or the password in a reply; a reply that is kept, shown or
// logged carries neither.

use crate::error::NntpError;

// What stands where the name or the password stood.
const HIDDEN: &str = "***";

// `text` with the name and the password of `login` hidden, wherever either
// stands as a word of its own, in any ASCII case. A name that is only part
// of a longer word is left: a short one would blank ordinary words.
pub(super) fn without_login(text: &str, login: Option<(&str, &str)>) -> String {
    let Some((name, password)) = login else {
        return text.to_owned();
    };
    // As sent, and as a quoted line in an error's text escapes it.
    let mut secrets = vec![name.to_owned(), password.to_owned()];
    secrets.extend([name, password].map(|secret| secret.escape_debug().to_string()));
    secrets.retain(|secret| !secret.is_empty());
    // The longest first: one may hold the other.
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets.dedup();

    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        let met = secrets.iter().find(|secret| {
            stands_at(rest, secret)
                && is_edge(out.chars().next_back(), secret.chars().next())
                && is_edge(
                    rest[secret.len()..].chars().next(),
                    secret.chars().next_back(),
                )
        });
        match met {
            Some(secret) => {
                out.push_str(HIDDEN);
                rest = &rest[secret.len()..];
            }
            None => {
                out.push(next);
                rest = &rest[next.len_utf8()..];
            }
        }
    }
    out
}

fn stands_at(text: &str, secret: &str) -> bool {
    text.get(..secret.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(secret))
}

// Whether a word ends between `outside` and `inside`, the characters on
// either side of one end of it.
fn is_edge(outside: Option<char>, inside: Option<char>) -> bool {
    let word = |c: Option<char>| c.is_some_and(char::is_alphanumeric);
    !(word(outside) && word(inside))
}

// `error` with the login hidden in whatever it quotes of the server's reply.
pub(super) fn error_without_login(error: NntpError, login: Option<(&str, &str)>) -> NntpError {
    match error {
        NntpError::UnexpectedResponse { code, message } => NntpError::UnexpectedResponse {
            code,
            message: without_login(&message, login),
        },
        NntpError::PostingFailed { message } => NntpError::PostingFailed {
            message: without_login(&message, login),
        },
        NntpError::MalformedResponse(fault) => {
            NntpError::MalformedResponse(fault.with_quotes(|quoted| without_login(quoted, login)))
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hidden(text: &str) -> String {
        without_login(text, Some(("bob", "s3cret!\"x")))
    }

    #[test]
    fn the_name_and_the_password_are_hidden_as_words() {
        assert_eq!(hidden("Login failed for bob"), "Login failed for ***");
        assert_eq!(hidden("<BOB>, pass=s3cret!\"x."), "<***>, pass=***.");
        assert_eq!(hidden("bob bob"), "*** ***");
        // As a quoted line in an error's text escapes it.
        assert_eq!(hidden(r#"line: "4 s3cret!\"x""#), r#"line: "4 ***""#);
    }

    #[test]
    fn ordinary_words_and_other_text_are_left() {
        for text in ["", "Authentication failed", "bobsled 12bob", "é bo"] {
            assert_eq!(hidden(text), text);
        }
        assert_eq!(without_login("for bob", None), "for bob");
        assert_eq!(without_login("for bob", Some(("", ""))), "for bob");
    }

    // One may hold the other, whole: neither shows through what is left.
    #[test]
    fn a_password_that_holds_the_name_is_hidden_whole() {
        assert_eq!(
            without_login("bad bob-99 for bob", Some(("bob", "bob-99"))),
            "bad *** for ***"
        );
    }
}
