// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::ops::Range;
use std::collections::BTreeSet;

use regorus::unstable::{Module, Parser, Source};

use crate::compile::{self, CompileError};
use crate::depth::TooDeep;
use crate::diagnostic::{Diagnostic, DiagnosticCode};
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
    let at = |code: DiagnosticCode, offset: Option<usize>, text: String| {
        let position = offset.and_then(|offset| loaded.position(offset));
        Diagnostic {
            code,
            line: position.map(|position| position.line),
            column: position.map(|position| position.column),
            text,
        }
    };

    if let Some(offset) = scan::too_deep(&text) {
        let (code, text) = describe_depth(TooDeep::Nesting);
        return Err(vec![at(code, Some(offset), text)]);
    }
    let module = parse(&text).map_err(|stop| {
        let message = parse(&loaded.text_for_messages())
            .err()
            .map_or(stop.message, |again| again.message);
        // A word that cannot be read stops the parser at the one before it.
        let offset = stop.word.map(|word| {
            let next = skip_blank(&text, word.end);
            loaded
                .unreadable()
                .filter(|unreadable| *unreadable == next)
                .unwrap_or(word.start)
        });
        vec![at(DiagnosticCode::Syntax, offset, message)]
    })?;

    let leaf = package_leaf(id);
    let package = [PACKAGE_ROOT, F::NAME, leaf.as_str()];
    let mut reads = Reads::default();
    let mut patterns = BTreeSet::new();
    let mut refused = BTreeSet::new();
    for (offset, finding) in walk(&module, &package) {
        if let Err((code, text)) = judge::<F>(finding, &package, &mut reads, &mut patterns) {
            refused.insert((offset, code, text));
        }
    }
    if !refused.is_empty() {
        return Err(refused
            .into_iter()
            .map(|(offset, code, text)| at(code, Some(offset), text))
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
        vec![at(DiagnosticCode::Syntax, None, error.to_string())]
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
    message: String,
}

fn parse(text: &str) -> Result<Module, Stop> {
    let no_place = |message| Stop {
        word: None,
        message,
    };
    let source = Source::from_contents_with_limits(
        compile::SOURCE_NAME.to_owned(),
        text.to_owned(),
        LOADED_LENGTHS.max_file_bytes,
        LOADED_LENGTHS.max_lines,
    )
    .map_err(|error| no_place(error.to_string()))?;
    let mut parser = Parser::new(&source).map_err(|error| no_place(error.to_string()))?;
    parser.set_max_col(LOADED_LENGTHS.max_col);
    match parser.parse() {
        Ok(module) => Ok(module),
        Err(error) => {
            let message = error.to_string();
            // The word it stopped at is a part of the text it was given.
            let word = parser.token_text();
            let start = word
                .as_ptr()
                .addr()
                .checked_sub(source.contents().as_ptr().addr());
            let word = start
                .map(|start| start..start + word.len())
                .filter(|word| word.end <= source.contents().len());
            Err(Stop { word, message })
        }
    }
}

type Refusal = (DiagnosticCode, String);

/// Notes what a finding reads or matches against, or says why it is refused.
fn judge<F: Family>(
    finding: Finding,
    package: &[&str],
    reads: &mut Reads<F>,
    patterns: &mut BTreeSet<String>,
) -> Result<(), Refusal> {
    match finding {
        Finding::Import(path) => match path.root {
            Root::Input => Err((
                DiagnosticCode::InputImport,
                "A rule cannot import `input`. Read it by its full path.".to_owned(),
            )),
            Root::Data => judge_data(&path, package),
        },
        Finding::Read(path) => judge_path::<F>(&path, package, reads),
        Finding::Alias(path) => match judge_path::<F>(&path, package, reads) {
            // The whole may have a name, as long as each use picks a part.
            Err((
                DiagnosticCode::WholeInput
                | DiagnosticCode::WholeSubject
                | DiagnosticCode::WholeFacts,
                _,
            )) => Ok(()),
            judged => judged,
        },
        Finding::UnsupportedBuiltin(name) => Err((
            DiagnosticCode::UnsupportedBuiltin,
            format!("`{name}` is not a function of this rule or a builtin rules may call."),
        )),
        Finding::DynamicPattern => Err((
            DiagnosticCode::DynamicPattern,
            "A regular expression must be written out as a text.".to_owned(),
        )),
        Finding::Pattern(pattern) => {
            patterns.insert(pattern);
            Ok(())
        }
        Finding::TooDeep(reason) => Err(describe_depth(reason)),
    }
}

fn describe_depth(reason: TooDeep) -> Refusal {
    let text = match reason {
        TooDeep::Cycle => "This uses itself, directly or through others.",
        TooDeep::Nesting => "This nests too deep.",
        TooDeep::Value => "This may build a value that nests too deep.",
        TooDeep::Pattern => "This regular expression nests too deep.",
    };
    (DiagnosticCode::TooDeep, text.to_owned())
}

fn judge_path<F: Family>(
    path: &Path,
    package: &[&str],
    reads: &mut Reads<F>,
) -> Result<(), Refusal> {
    match path.root {
        Root::Input => judge_input::<F>(path, reads),
        Root::Data => judge_data(path, package),
    }
}

fn judge_data(path: &Path, package: &[&str]) -> Result<(), Refusal> {
    match own_name(path, package) {
        Some(_) => Ok(()),
        None => Err((
            DiagnosticCode::OutsideData,
            "A rule can read nothing under `data` but its own rules, each by name.".to_owned(),
        )),
    }
}

fn judge_input<F: Family>(path: &Path, reads: &mut Reads<F>) -> Result<(), Refusal> {
    let [Step::Name(section), rest @ ..] = path.steps.as_slice() else {
        return Err((
            DiagnosticCode::WholeInput,
            format!(
                "Read a field under `input.{}` or a fact under `input.{FACTS}`.",
                F::SUBJECT
            ),
        ));
    };
    let step = rest.first();
    if section == F::SUBJECT {
        Section {
            name: F::SUBJECT,
            catalog: F::FIELDS,
            read: &mut reads.fields,
            whole: DiagnosticCode::WholeSubject,
            dynamic: DiagnosticCode::DynamicField,
            unknown: DiagnosticCode::UnknownField,
        }
        .judge(step)
    } else if section == FACTS {
        Section {
            name: FACTS,
            catalog: F::FACTS,
            read: &mut reads.facts,
            whole: DiagnosticCode::WholeFacts,
            dynamic: DiagnosticCode::DynamicFact,
            unknown: DiagnosticCode::UnknownFact,
        }
        .judge(step)
    } else {
        Err((
            DiagnosticCode::UnknownSection,
            format!("There is no `input.{section}`."),
        ))
    }
}

/// One section of the input.
struct Section<'r, N: Name> {
    name: &'static str,
    catalog: &'static [FieldSpec<N>],
    read: &'r mut BTreeSet<N>,
    whole: DiagnosticCode,
    dynamic: DiagnosticCode,
    unknown: DiagnosticCode,
}

impl<N: Name> Section<'_, N> {
    fn judge(self, step: Option<&Step>) -> Result<(), Refusal> {
        let section = self.name;
        match step {
            None => Err((
                self.whole,
                format!("Read `input.{section}` one name at a time."),
            )),
            Some(Step::Computed) => Err((
                self.dynamic,
                format!("A name under `input.{section}` must be written out."),
            )),
            // From here on it is the enum, never the text.
            Some(Step::Name(name)) => {
                let named = self.catalog.iter().find(|spec| spec.field.name() == name);
                let Some(spec) = named else {
                    return Err((
                        self.unknown,
                        format!("There is no `input.{section}.{name}`."),
                    ));
                };
                self.read.insert(spec.field);
                Ok(())
            }
        }
    }
}
