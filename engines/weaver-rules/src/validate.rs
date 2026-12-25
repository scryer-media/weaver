// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::ops::Range;
use std::collections::BTreeSet;

use regorus::unstable::{Module, Parser, Source};

use crate::compile::{self, CompileError};
use crate::depth::TooDeep;
use crate::diagnostic::{Diagnostic, DiagnosticCause};
use crate::family::{Family, FieldSpec, Name};
use crate::limits::Limits;
use crate::references::{FACTS, Finding, Path, Root, Step, own_name, walk};
use crate::rule::{PACKAGE_ROOT, Reads, RuleId, SourceHash, package_leaf};
use crate::scan;
use crate::source::{LOADED_LENGTHS, LoadedSource, measure, skip_blank};

/// A rule that may be saved and loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked<F: Family> {
    pub reads: Reads<F>,
    pub hash: SourceHash,
}

/// Checks a rule as [`crate::Engine::build`] does, and learns what it reads.
/// The caller's thread needs [`crate::MIN_STACK_BYTES`] of stack.
pub fn check<F: Family>(id: RuleId, rego: &str) -> Result<Checked<F>, Vec<Diagnostic>> {
    check_with::<F>(id, rego, &F::limits()).map(|accepted| accepted.checked)
}

/// A rule that passed the check, loaded and analysed, ready to run.
pub(crate) struct Accepted<F: Family> {
    pub(crate) checked: Checked<F>,
    pub(crate) engine: regorus::Engine,
    /// The regular expressions it matches against.
    pub(crate) patterns: BTreeSet<String>,
}

/// [`check`] under other limits.
pub(crate) fn check_with<F: Family>(
    id: RuleId,
    rego: &str,
    limits: &Limits,
) -> Result<Accepted<F>, Vec<Diagnostic>> {
    measure(rego, limits).map_err(|over| vec![over])?;
    let loaded = LoadedSource::new::<F>(id, rego);
    let text = loaded.text();
    let at = |cause: DiagnosticCause, offset: Option<usize>| {
        let position = offset.and_then(|offset| loaded.position(offset));
        Diagnostic {
            cause,
            line: position.map(|position| position.line),
            column: position.map(|position| position.column),
        }
    };

    if let Some(offset) = scan::too_deep(&text) {
        let cause = DiagnosticCause::TooDeep(TooDeep::Nesting);
        return Err(vec![at(cause, Some(offset))]);
    }
    let module = parse(&text).map_err(|stop| {
        let error = parse(&loaded.text_for_messages())
            .err()
            .map_or(stop.error, |again| again.error);
        // A word that cannot be read stops the parser at the one before it.
        let offset = stop.word.map(|word| {
            let next = skip_blank(&text, word.end);
            loaded
                .unreadable()
                .filter(|unreadable| *unreadable == next)
                .unwrap_or(word.start)
        });
        vec![at(error.into(), offset)]
    })?;

    let leaf = package_leaf(id);
    let package = [PACKAGE_ROOT, F::NAME, leaf.as_str()];
    let mut reads = Reads::default();
    let mut patterns = BTreeSet::new();
    let mut refused = BTreeSet::new();
    for (offset, finding) in walk(&module, &package) {
        if let Err(cause) = judge::<F>(finding, &package, &mut reads, &mut patterns) {
            refused.insert((offset, cause));
        }
    }
    if !refused.is_empty() {
        return Err(refused
            .into_iter()
            .map(|(offset, cause)| at(cause, Some(offset)))
            .collect());
    }

    // What Regorus only finds when it analyses a rule comes without a place.
    let analyse = |text: String| {
        let mut engine = compile::engine();
        compile::load::<F>(&mut engine, id, text)?;
        compile::prepare(&mut engine)?;
        Ok::<_, CompileError>(engine)
    };
    let engine = analyse(text).map_err(|error| {
        let error = analyse(loaded.text_for_messages()).err().unwrap_or(error);
        vec![at(error.into(), None)]
    })?;
    let hash = SourceHash::of(rego);
    Ok(Accepted {
        checked: Checked { reads, hash },
        engine,
        patterns,
    })
}

/// Where and why the parser stopped.
struct Stop {
    /// The word it was at, in bytes of the text.
    word: Option<Range<usize>>,
    error: CompileError,
}

fn parse(text: &str) -> Result<Module, Stop> {
    let no_place = |error| Stop { word: None, error };
    let source = Source::from_contents_with_limits(
        compile::SOURCE_NAME.to_owned(),
        text.to_owned(),
        LOADED_LENGTHS.max_file_bytes,
        LOADED_LENGTHS.max_lines,
    )
    .map_err(|error| no_place(CompileError::regorus(error)))?;
    let mut parser =
        Parser::new(&source).map_err(|error| no_place(CompileError::regorus(error)))?;
    parser.set_max_col(LOADED_LENGTHS.max_col);
    match parser.parse() {
        Ok(module) => Ok(module),
        Err(error) => {
            // The word it stopped at is a part of the text it was given.
            let word = parser.token_text();
            let start = word
                .as_ptr()
                .addr()
                .checked_sub(source.contents().as_ptr().addr());
            let word = start
                .map(|start| start..start + word.len())
                .filter(|word| word.end <= source.contents().len());
            Err(Stop {
                word,
                error: CompileError::regorus(error),
            })
        }
    }
}

/// Notes what a finding reads or matches against, or says why it is refused.
fn judge<F: Family>(
    finding: Finding,
    package: &[&str],
    reads: &mut Reads<F>,
    patterns: &mut BTreeSet<String>,
) -> Result<(), DiagnosticCause> {
    match finding {
        Finding::Import(path) => match path.root {
            Root::Input => Err(DiagnosticCause::InputImport),
            Root::Data => judge_data(&path, package),
        },
        Finding::Read(path) => judge_path::<F>(&path, package, reads),
        Finding::Alias(path) => match judge_path::<F>(&path, package, reads) {
            // The whole may have a name, as long as each use picks a part.
            Err(
                DiagnosticCause::WholeInput { .. }
                | DiagnosticCause::WholeSubject { .. }
                | DiagnosticCause::WholeFacts,
            ) => Ok(()),
            judged => judged,
        },
        Finding::UnsupportedBuiltin(name) => Err(DiagnosticCause::UnsupportedBuiltin { name }),
        Finding::DynamicPattern => Err(DiagnosticCause::DynamicPattern),
        Finding::Pattern(pattern) => {
            patterns.insert(pattern);
            Ok(())
        }
        Finding::TooDeep(reason) => Err(DiagnosticCause::TooDeep(reason)),
    }
}

fn judge_path<F: Family>(
    path: &Path,
    package: &[&str],
    reads: &mut Reads<F>,
) -> Result<(), DiagnosticCause> {
    match path.root {
        Root::Input => judge_input::<F>(path, reads),
        Root::Data => judge_data(path, package),
    }
}

fn judge_data(path: &Path, package: &[&str]) -> Result<(), DiagnosticCause> {
    match own_name(path, package) {
        Some(_) => Ok(()),
        None => Err(DiagnosticCause::OutsideData),
    }
}

fn judge_input<F: Family>(path: &Path, reads: &mut Reads<F>) -> Result<(), DiagnosticCause> {
    let [Step::Name(section), rest @ ..] = path.steps.as_slice() else {
        return Err(DiagnosticCause::WholeInput {
            subject: F::SUBJECT,
        });
    };
    let step = rest.first();
    if section == F::SUBJECT {
        Section {
            catalog: F::FIELDS,
            read: &mut reads.fields,
            whole: DiagnosticCause::WholeSubject {
                subject: F::SUBJECT,
            },
            dynamic: DiagnosticCause::DynamicField {
                subject: F::SUBJECT,
            },
            unknown: |name| DiagnosticCause::UnknownField {
                subject: F::SUBJECT,
                name,
            },
        }
        .judge(step)
    } else if section == FACTS {
        Section {
            catalog: F::FACTS,
            read: &mut reads.facts,
            whole: DiagnosticCause::WholeFacts,
            dynamic: DiagnosticCause::DynamicFact,
            unknown: |name| DiagnosticCause::UnknownFact { name },
        }
        .judge(step)
    } else {
        Err(DiagnosticCause::UnknownSection {
            section: section.clone(),
        })
    }
}

/// One section of the input.
struct Section<'r, N: Name> {
    catalog: &'static [FieldSpec<N>],
    read: &'r mut BTreeSet<N>,
    whole: DiagnosticCause,
    dynamic: DiagnosticCause,
    /// The refusal of a name the catalog does not have.
    unknown: fn(String) -> DiagnosticCause,
}

impl<N: Name> Section<'_, N> {
    fn judge(self, step: Option<&Step>) -> Result<(), DiagnosticCause> {
        match step {
            None => Err(self.whole),
            Some(Step::Computed) => Err(self.dynamic),
            // From here on it is the enum, never the text.
            Some(Step::Name(name)) => {
                let named = self.catalog.iter().find(|spec| spec.field.name() == name);
                let Some(spec) = named else {
                    return Err((self.unknown)(name.clone()));
                };
                self.read.insert(spec.field);
                Ok(())
            }
        }
    }
}
