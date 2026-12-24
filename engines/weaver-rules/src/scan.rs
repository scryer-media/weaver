// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bounds how deep a source nests before it is parsed.
//!
//! The parser recurses into what it reads, so what it could not survive is
//! refused from the words alone. Every level takes a share of one budget, as
//! in [`crate::depth`].

use regorus::unstable::{Lexer, Source, Token, TokenKind};

use crate::depth::{BUDGET, share};
use crate::source::{LOADED_LENGTHS, token_end, token_start};

/// An open parenthesis or index.
const BRACKET: u64 = share(40);
/// An open array, set, object, comprehension or body.
const COLLECTION: u64 = share(16);
/// A leading minus or `not`.
const PREFIX: u64 = share(37);
/// One more operator or reference part in the same expression.
const PART: u64 = share(860);

/// The parser reads a collection again for each kind it may turn out to be,
/// so its work multiplies with every one that is inside another.
const COLLECTIONS: usize = 8;

/// An open bracket.
#[derive(Default)]
struct Open {
    share: u64,
    collection: bool,
    /// What the expression being read inside it has spent.
    expression: u64,
}

/// The offset of the first word that nests too deep.
pub(crate) fn too_deep(text: &str) -> Option<usize> {
    let source = Source::from_contents_with_limits(
        String::new(),
        text.to_owned(),
        LOADED_LENGTHS.max_file_bytes,
        LOADED_LENGTHS.max_lines,
    )
    .ok()?;
    let mut lexer = Lexer::new(&source);
    lexer.set_max_col(LOADED_LENGTHS.max_col);

    let mut open = vec![Open::default()];
    let mut spent = 0_u64;
    let mut collections = 0_usize;
    // The end of the previous word, when it ended an operand.
    let mut operand: Option<usize> = None;
    // What cannot be read is refused by the parser at the same place.
    while let Ok(token) = lexer.next_token() {
        if token.0 == TokenKind::Eof {
            break;
        }
        let start = token_start(&token);
        let word = word(&token);
        let starts_expression = match word {
            Word::Separator => true,
            Word::Operand | Word::Not | Word::OpenCollection => operand.is_some(),
            _ => false,
        };
        let current = open.last_mut()?;
        if starts_expression {
            spent -= std::mem::take(&mut current.expression);
        }
        let index = word == Word::OpenSquare && operand == Some(start);
        let part = match word {
            Word::Operator | Word::NegativeNumber if operand.is_some() => PART,
            Word::Operator if token.1.text() == "-" => PREFIX,
            Word::Operator => PART,
            Word::Not => PREFIX,
            Word::OpenParenthesis if operand.is_some() => PART,
            Word::OpenSquare if index => PART,
            _ => 0,
        };
        current.expression += part;
        spent += part;

        let opened = match word {
            Word::OpenParenthesis => Some((BRACKET, false)),
            Word::OpenSquare if index => Some((BRACKET, false)),
            Word::OpenSquare | Word::OpenCollection => Some((COLLECTION, true)),
            _ => None,
        };
        if let Some((share, collection)) = opened {
            spent += share;
            collections += usize::from(collection);
            open.push(Open {
                share,
                collection,
                expression: 0,
            });
        }
        if word == Word::Close
            && open.len() > 1
            && let Some(closed) = open.pop()
        {
            spent -= closed.share + closed.expression;
            collections -= usize::from(closed.collection);
        }
        if spent > BUDGET || collections > COLLECTIONS {
            return Some(start);
        }
        operand = matches!(word, Word::Operand | Word::NegativeNumber | Word::Close)
            .then(|| token_end(&token));
    }
    None
}

/// What a word does to how deep the source nests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Word {
    Operand,
    /// An operand on its own, and a subtraction after another operand.
    NegativeNumber,
    Operator,
    Not,
    Separator,
    OpenParenthesis,
    OpenSquare,
    OpenCollection,
    Close,
}

fn word(token: &Token) -> Word {
    let text = token.1.text();
    match token.0 {
        TokenKind::Number if text.starts_with('-') => Word::NegativeNumber,
        TokenKind::Ident if text == "in" => Word::Operator,
        TokenKind::Ident if text == "not" => Word::Not,
        TokenKind::Symbol => match text {
            "(" => Word::OpenParenthesis,
            "[" => Word::OpenSquare,
            "{" => Word::OpenCollection,
            ")" | "]" | "}" => Word::Close,
            "," | ";" | ":" => Word::Separator,
            _ => Word::Operator,
        },
        _ => Word::Operand,
    }
}
