// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The codes a refusal goes by, and one as a GraphQL answer gives it.

pub use weaver_server_db::persistence::refusal_code::*;

// A code in a GraphQL answer is its word: the released fields are `String`s.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusalWord(pub RefusalCode);

impl async_graphql::OutputType for RefusalWord {
    fn type_name() -> std::borrow::Cow<'static, str> {
        <String as async_graphql::OutputType>::type_name()
    }

    fn create_type_info(registry: &mut async_graphql::registry::Registry) -> String {
        <String as async_graphql::OutputType>::create_type_info(registry)
    }

    async fn resolve(
        &self,
        _ctx: &async_graphql::ContextSelectionSet<'_>,
        _field: &async_graphql::Positioned<async_graphql::parser::types::Field>,
    ) -> async_graphql::ServerResult<async_graphql::Value> {
        Ok(async_graphql::Value::String(self.0.as_str().to_owned()))
    }
}
