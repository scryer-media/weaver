// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Rules written in Rego, judged against one subject at a time.
//!
//! An operator writes a rule. The engine learns from its source which fields
//! and facts it reads, holds it while one of those facts is unknown, runs it
//! within a time budget, and hands the outputs it set to a [`Family`], which
//! says what they mean.

pub mod builder;
mod builtins;
mod compile;
mod depth;
mod diagnostic;
mod engine;
mod family;
mod input;
pub mod job;
mod limits;
mod output;
mod patterns;
mod references;
mod rule;
mod scan;
mod source;
mod validate;
mod value;

pub use depth::TooDeep;
pub use diagnostic::{Diagnostic, DiagnosticCause, DiagnosticCode};
pub use engine::{Engine, Evaluator, Failure, Judged, Loaded, Outcome, Refused};
pub use family::{Family, FieldSpec, HeadKind, HeadSpec, Name};
pub use input::{Input, Observation};
pub use limits::{Limits, MIN_STACK_BYTES};
pub use output::{Heads, OutputProblem, OutputProblemKind};
pub use rule::{Reads, Revision, RuleId, RuleSource, SourceHash};
pub use validate::{Checked, check};
pub use value::{Scalar, ScalarKind};
