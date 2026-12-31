// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a webhook sends. `template` turns a saved template and an event's
// facts into a body, URL or header value; `headers` checks the headers an
// operator adds; `signature` signs the body that goes out.
//
// Nothing here dials, stores or reads a setting: facts come through
// `template::Facts`, and secrets through `template::Secrets` or handed in.

mod escape;
pub mod headers;
mod parse;
pub mod signature;
pub mod template;

#[cfg(test)]
mod tests;

pub use escape::Escape;
pub use headers::{HeaderError, HeadersError, validate_header, validate_headers};
pub use signature::{
    ID_HEADER, SIGNATURE_HEADER, SecretError, Signature, SignatureError, SignatureScheme,
    SigningKey, TIMESTAMP_HEADER, sign, verify,
};
pub use template::{
    Fact, FactKind, Facts, FilterName, NoSecrets, RenderError, SecretText, Secrets, Template,
    TemplateError,
};
