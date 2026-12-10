// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The ready stack: encoded articles waiting for a posting worker, in any
// order the workers take them. Each holds its bytes reserved from the posting
// buffer, in the ledger's pool, from when it was encoded until the posting
// worker that took it has sent it, whatever the answer.

use std::collections::VecDeque;

use super::ledger::Post;

// One encoded article, its headers still to be added.
pub(crate) struct ReadyArticle {
    pub(super) post: Post,
    pub(super) file_size: u64,
    pub(super) total_parts: u32,
    // The part's raw bytes.
    pub(super) raw_len: u64,
    // From `=ybegin` to the end of `=yend`.
    pub(super) bytes: Vec<u8>,
    // Where the `=ybegin` and `=ypart` lines end in `bytes`.
    pub(super) ybegin_end: usize,
    // The bytes of the pool this article holds.
    pub(super) reserved: u64,
}

#[derive(Default)]
pub(super) struct Stack {
    articles: VecDeque<ReadyArticle>,
}

impl Stack {
    pub(super) fn push(&mut self, article: ReadyArticle) {
        self.articles.push_back(article);
    }

    // An article a worker took and could not start: first again.
    pub(super) fn put_back(&mut self, article: ReadyArticle) {
        self.articles.push_front(article);
    }

    pub(super) fn take(&mut self) -> Option<ReadyArticle> {
        self.articles.pop_front()
    }

    pub(super) fn has_any(&self) -> bool {
        !self.articles.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.articles.len()
    }
}
