// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The thread every rule is checked and judged on. A rule is held to a depth
// this thread's stack is known to take. One request is one chunk of jobs at
// most, so a check never waits for more than one chunk.

use std::io;
use std::sync::mpsc;
use std::thread;

use tokio::sync::oneshot;
use weaver_rules::builder::{self, EncodeError, Model, Problems};
use weaver_rules::job::{Job, JobDecision, JobHead, Unmeasured};
use weaver_rules::{
    Checked, Diagnostic, Engine, Evaluator, Failure, Input, Judged, Limits, MIN_STACK_BYTES,
    Outcome, Refused, Revision, RuleId, RuleSource, check,
};
use weaver_server_rules_store::LoadedSource;

use crate::ruleset::{engine_id, engine_revision};

/// A rule as it is given to be kept or tried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NewSource {
    Model(Model<JobHead>),
    Rego(String),
}

/// What one rule would do with one job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TryOutcome {
    NoMatch,
    Decided(JobDecision),
    /// It reads these facts, which are unknown.
    Held(Vec<(&'static str, Unmeasured)>),
    Failed(Failure<JobHead>),
    NoSuchJob,
}

/// The most jobs one request judges.
pub(crate) const JUDGE_CHUNK: usize = 16;

// The two ids a rule is checked under before it has one.
const NEW_RULE: RuleId = RuleId(0);
const NEW_RULE_AGAIN: RuleId = RuleId(u32::MAX);

/// A rule that passed its check, as it is stored.
#[derive(Debug)]
pub(crate) struct Prepared {
    pub(crate) rego: String,
    pub(crate) checked: Checked,
    pub(crate) model: Option<Vec<u8>>,
}

/// Why a rule may not be stored.
#[derive(Debug)]
pub(crate) enum Rejected {
    Rego(Vec<Diagnostic>),
    Form(Problems),
    FormTooLarge(EncodeError),
}

/// The thread has ended, so nothing can be checked or judged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the thread that judges rules has stopped")]
pub struct JudgeStopped;

enum Request {
    Build {
        sources: Vec<LoadedSource>,
        reply: oneshot::Sender<(Engine<Job>, Vec<Refused>)>,
    },
    Judge {
        engine: Engine<Job>,
        // Which set of rules `engine` is of.
        set: u64,
        // Each with the rules to judge it by, sorted.
        jobs: Vec<(Input<Job>, Vec<RuleId>)>,
        // What came of each job, in the same order.
        reply: oneshot::Sender<Vec<Vec<Judged<Job>>>>,
    },
    Prepare {
        id: Option<RuleId>,
        source: NewSource,
        reply: oneshot::Sender<Result<Prepared, Rejected>>,
    },
    Write {
        model: Model<JobHead>,
        reply: oneshot::Sender<Result<String, Rejected>>,
    },
    Try {
        source: NewSource,
        input: Input<Job>,
        reply: oneshot::Sender<Result<TryOutcome, Rejected>>,
    },
}

/// Hands work to the thread, which ends with the last of these.
pub(crate) struct Judge {
    requests: mpsc::Sender<Request>,
}

impl Judge {
    /// Starts the thread. Rules run under `limits`.
    pub(crate) fn start(limits: Limits) -> io::Result<Self> {
        let (requests, waiting) = mpsc::channel();
        thread::Builder::new()
            .name("weaver-rules".to_owned())
            .stack_size(MIN_STACK_BYTES)
            .spawn(move || serve(&waiting, limits))?;
        Ok(Self { requests })
    }

    async fn ask<T>(
        &self,
        request: impl FnOnce(oneshot::Sender<T>) -> Request,
    ) -> Result<T, JudgeStopped> {
        let (reply, answer) = oneshot::channel();
        self.requests
            .send(request(reply))
            .map_err(|_| JudgeStopped)?;
        answer.await.map_err(|_| JudgeStopped)
    }

    pub(crate) async fn build(
        &self,
        sources: Vec<LoadedSource>,
    ) -> Result<(Engine<Job>, Vec<Refused>), JudgeStopped> {
        self.ask(|reply| Request::Build { sources, reply }).await
    }

    /// Judges each job by the rules next to it, which are sorted, and answers
    /// for each in the same order. The caller gives at most [`JUDGE_CHUNK`].
    pub(crate) async fn judge(
        &self,
        engine: &Engine<Job>,
        set: u64,
        jobs: Vec<(Input<Job>, Vec<RuleId>)>,
    ) -> Result<Vec<Vec<Judged<Job>>>, JudgeStopped> {
        let engine = engine.clone();
        self.ask(|reply| Request::Judge {
            engine,
            set,
            jobs,
            reply,
        })
        .await
    }

    /// Checks a rule, one with no id yet when `id` is none.
    pub(crate) async fn prepare(
        &self,
        id: Option<RuleId>,
        source: NewSource,
    ) -> Result<Result<Prepared, Rejected>, JudgeStopped> {
        self.ask(|reply| Request::Prepare { id, source, reply })
            .await
    }

    pub(crate) async fn write(
        &self,
        model: Model<JobHead>,
    ) -> Result<Result<String, Rejected>, JudgeStopped> {
        self.ask(|reply| Request::Write { model, reply }).await
    }

    pub(crate) async fn try_rule(
        &self,
        source: NewSource,
        input: Input<Job>,
    ) -> Result<Result<TryOutcome, Rejected>, JudgeStopped> {
        self.ask(|reply| Request::Try {
            source,
            input,
            reply,
        })
        .await
    }
}

fn serve(waiting: &mpsc::Receiver<Request>, limits: Limits) {
    let mut held: Option<(u64, Evaluator<Job>)> = None;
    // An answer nobody waits for any more is dropped.
    while let Ok(request) = waiting.recv() {
        match request {
            Request::Build { sources, reply } => {
                let rules: Vec<RuleSource<'_>> = sources
                    .iter()
                    .map(|source| RuleSource {
                        id: engine_id(source.rule_id),
                        revision: engine_revision(source.revision),
                        rego: &source.rego,
                    })
                    .collect();
                let _ = reply.send(Engine::build_with_limits(&rules, limits));
            }
            Request::Judge {
                engine,
                set,
                jobs,
                reply,
            } => {
                let mut evaluator = match held.take() {
                    Some((of, evaluator)) if of == set => evaluator,
                    Some(_) | None => engine.evaluator(),
                };
                let judged = jobs
                    .iter()
                    .map(|(input, wanted)| {
                        let mut judged = Vec::with_capacity(wanted.len());
                        evaluator.judge(
                            input,
                            |rule| wanted.binary_search(&rule).is_ok(),
                            &mut judged,
                        );
                        judged
                    })
                    .collect();
                held = Some((set, evaluator));
                let _ = reply.send(judged);
            }
            Request::Prepare { id, source, reply } => {
                let _ = reply.send(prepare(id, source));
            }
            Request::Write { model, reply } => {
                let _ = reply.send(write(NEW_RULE, &model).map(|(rego, _)| rego));
            }
            Request::Try {
                source,
                input,
                reply,
            } => {
                let _ = reply.send(try_rule(source, &input, limits));
            }
        }
    }
}

// A form as the text of a rule and as it is stored.
fn write(id: RuleId, model: &Model<JobHead>) -> Result<(String, Vec<u8>), Rejected> {
    let rego = builder::write::<Job>(id, model).map_err(Rejected::Form)?;
    let model = builder::encode(model).map_err(Rejected::FormTooLarge)?;
    Ok((rego, model))
}

fn prepare(id: Option<RuleId>, source: NewSource) -> Result<Prepared, Rejected> {
    let (rego, model) = match source {
        NewSource::Rego(rego) => (rego, None),
        NewSource::Model(model) => {
            let (rego, model) = write(id.unwrap_or(NEW_RULE), &model)?;
            (rego, Some(model))
        }
    };
    let checked = match id {
        Some(id) => check::<Job>(id, &rego),
        // The engine names the package after the id and ignores the one in the
        // text, so the id matters only to a rule that names its own package in
        // a path. Such a path is right under one id alone. A text that passes
        // under two has none, and passes under any.
        None => check::<Job>(NEW_RULE, &rego).and_then(|_| check::<Job>(NEW_RULE_AGAIN, &rego)),
    }
    .map_err(Rejected::Rego)?;
    Ok(Prepared {
        rego,
        checked,
        model,
    })
}

fn try_rule(source: NewSource, input: &Input<Job>, limits: Limits) -> Result<TryOutcome, Rejected> {
    let prepared = prepare(None, source)?;
    let rule = RuleSource {
        id: NEW_RULE,
        revision: Revision(1),
        rego: &prepared.rego,
    };
    let (engine, mut refused) = Engine::<Job>::build_with_limits(&[rule], limits);
    if let Some(refused) = refused.pop() {
        return Err(Rejected::Rego(refused.diagnostics));
    }
    let mut judged = Vec::with_capacity(1);
    engine.evaluator().judge(input, |_| true, &mut judged);
    // The engine holds one rule, so there is one outcome.
    Ok(judged
        .pop()
        .map_or(TryOutcome::NoMatch, |judged| match judged.outcome {
            Outcome::NoMatch => TryOutcome::NoMatch,
            Outcome::Decided(decision) => TryOutcome::Decided(decision),
            Outcome::Held(unknown) => TryOutcome::Held(unknown),
            Outcome::Failed(failure) => TryOutcome::Failed(failure),
        }))
}
