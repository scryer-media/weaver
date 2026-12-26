// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The codes a refusal goes by, and one as a GraphQL answer gives it.

pub use weaver_server_db::persistence::refusal_code::*;

// A code in a GraphQL answer is its word: the released fields are `String`s.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusalWord(pub RefusalCode);

impl graphql_turbo::OutputType for RefusalWord {
    fn type_name() -> std::borrow::Cow<'static, str> {
        <String as graphql_turbo::OutputType>::type_name()
    }

    fn create_type_info(
        registry: &mut graphql_turbo::registry::Registry,
    ) -> graphql_turbo::registry::Text {
        <String as graphql_turbo::OutputType>::create_type_info(registry)
    }
}

impl graphql_turbo::Output for RefusalWord {
    fn view(&self) -> graphql_turbo::resolver_utils::View<'_> {
        graphql_turbo::resolver_utils::View::string(self.0.as_str())
    }
}
