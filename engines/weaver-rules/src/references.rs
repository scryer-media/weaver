// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Walks a parsed rule and lists what it reads and calls.
//!
//! A path under `input` or `data` is followed through `:=` aliases, imports
//! and `object.get`. Where a part of it is not a literal, the path says so.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use regorus::unstable::{
    AssignOp, Expr, ExprRef, Import, Literal, LiteralStmt, Module, Query, Rule, RuleAssign,
    RuleHead,
};

use crate::builtins;
use crate::depth::{self, CALL, Definition, DefinitionKind, EXPRESSION, LOOP, QUERY, TooDeep, Use};

/// The input section that holds the facts.
pub(crate) const FACTS: &str = "facts";

/// Expressions one inside another. Preparing a rule recurses into them.
const EXPRESSION_DEPTH: u32 = 119;

/// How much deeper than its arguments the result of a builtin can be.
const BUILTIN_VALUE_DEPTH: u64 = 2;

const OBJECT_GET: [&str; 2] = ["object", "get"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Root {
    Input,
    Data,
}

/// One part of a path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    Name(String),
    /// Anything but a literal text.
    Computed,
}

/// A path under `input` or `data`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Path {
    pub(crate) root: Root,
    pub(crate) steps: Vec<Step>,
}

/// Something the walk found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Finding {
    Import(Path),
    Read(Path),
    /// The path is given a name. What the rule does with the name is found
    /// where it uses it.
    Alias(Path),
    UnsupportedBuiltin(String),
    DynamicPattern,
    /// A regular expression, written out.
    Pattern(String),
    TooDeep(TooDeep),
}

/// Everything found, each with its offset in the source.
pub(crate) fn walk(module: &Module, package: &[&str]) -> Vec<(usize, Finding)> {
    let mut walker = Walker::new(module, package);
    for rule in &module.policy {
        walker.rule(rule);
    }
    walker.finish()
}

/// What a name inside a query stands for.
enum Binding {
    /// A value of the query's own.
    Local,
    Alias(Path),
}

/// A reference taken apart: `a.b[c]` is `a` and two steps.
struct Chain<'m> {
    root: &'m Expr,
    steps: Vec<Part<'m>>,
}

struct Part<'m> {
    step: Step,
    /// What a computed step is computed from.
    index: Option<&'m ExprRef>,
}

/// A function used by name.
struct Call<'m> {
    offset: usize,
    path: Vec<String>,
    /// Named through the rule's own package path, so never a builtin.
    in_package: bool,
    /// The first argument, unless the function only takes another's place.
    first: Option<&'m Expr>,
}

struct Walker<'m> {
    package: &'m [&'m str],
    imports: HashMap<&'m str, Path>,
    /// The rule has an `object` of its own, so `object.get` may not be the
    /// builtin.
    own_object: bool,
    scopes: Vec<HashMap<&'m str, Binding>>,
    findings: Vec<(usize, Finding)>,
    calls: Vec<Call<'m>>,
    /// What `object.get` was given, for when another function takes its
    /// place.
    object_gets: Vec<(usize, Path)>,
    definitions: Vec<Definition>,
    /// Uses of the definition being walked.
    uses: Vec<Use>,
    deepest: u64,
    /// Where the walk is, in shares and in expressions.
    at: u64,
    depth: u32,
    /// Loops of the query being walked.
    loops: u64,
}

impl<'m> Walker<'m> {
    fn new(module: &'m Module, package: &'m [&'m str]) -> Self {
        let mut walker = Self {
            package,
            imports: HashMap::new(),
            own_object: false,
            scopes: Vec::new(),
            findings: Vec::new(),
            calls: Vec::new(),
            object_gets: Vec::new(),
            definitions: Vec::new(),
            uses: Vec::new(),
            deepest: 0,
            at: 0,
            depth: 0,
            loops: 0,
        };
        for import in &module.imports {
            walker.import(import);
        }
        walker.own_object = walker.imports.contains_key(OBJECT_GET[0])
            || module
                .policy
                .iter()
                .any(|rule| root_name(chain(head_reference(rule)).root) == Some(OBJECT_GET[0]));
        walker
    }

    fn finish(mut self) -> Vec<(usize, Finding)> {
        let replaced = self.definitions.iter().any(|definition| {
            definition.kind == DefinitionKind::Replacement && definition.path == OBJECT_GET
        });
        if replaced {
            for (offset, path) in self.object_gets {
                self.findings.push((offset, Finding::Read(path)));
            }
        }
        let own: HashSet<&[String]> = self
            .definitions
            .iter()
            .filter(|definition| definition.kind != DefinitionKind::Replacement)
            .map(|definition| definition.path.as_slice())
            .collect();
        for call in self.calls {
            if own.contains(call.path.as_slice()) {
                continue;
            }
            let name = call.path.join(".");
            let finding = if call.in_package || !builtins::is_allowed(&name) {
                Finding::UnsupportedBuiltin(name)
            } else if builtins::takes_pattern(&name) {
                match call.first.map(step) {
                    Some(Step::Name(pattern)) if !builtins::pattern_too_deep(&pattern) => {
                        Finding::Pattern(pattern)
                    }
                    Some(Step::Name(_)) => Finding::TooDeep(TooDeep::Pattern),
                    Some(Step::Computed) | None => Finding::DynamicPattern,
                }
            } else {
                continue;
            };
            self.findings.push((call.offset, finding));
        }
        if let Err((reason, offset)) = depth::check(&self.definitions) {
            self.findings.push((offset, Finding::TooDeep(reason)));
        }
        self.findings
    }

    fn import(&mut self, import: &'m Import) {
        let chain = chain(&import.refr);
        let Some(root) = root_name(chain.root).and_then(section_root) else {
            return;
        };
        let path = Path {
            root,
            steps: chain.steps.into_iter().map(|part| part.step).collect(),
        };
        let name = match &import.r#as {
            Some(name) => Some(name.text()),
            None => last_name(&import.refr),
        };
        if let Some(name) = name {
            self.imports.insert(name, path.clone());
        }
        self.findings
            .push((offset(&import.refr), Finding::Import(path)));
    }

    fn rule(&mut self, rule: &'m Rule) {
        let reference = head_reference(rule);
        let (kind, args) = match rule {
            Rule::Spec {
                head: RuleHead::Func { args, .. },
                ..
            } => (DefinitionKind::Function, args.as_slice()),
            Rule::Default { args, .. } if !args.is_empty() => {
                (DefinitionKind::Function, args.as_slice())
            }
            Rule::Spec { .. } | Rule::Default { .. } => (DefinitionKind::Rule, [].as_slice()),
        };
        self.uses.clear();
        (self.deepest, self.at, self.depth) = (0, 0, 0);

        let mut scope = HashMap::new();
        for name in args.iter().flat_map(|arg| pattern_names(arg)) {
            bind(&mut scope, name);
        }
        self.scopes.push(scope);
        let mut grows = self.deepest_of(args.iter());
        grows = grows.max(match rule {
            Rule::Spec { head, bodies, .. } => {
                let mut most = 0;
                if bodies.is_empty() {
                    most = self.in_loops(|walker| walker.head(head));
                }
                for body in bodies {
                    let grows = self.query(&body.query, |walker| {
                        let own = walker.assigned(body.assign.as_ref());
                        if body.is_else {
                            own
                        } else {
                            own.max(walker.head(head))
                        }
                    });
                    most = most.max(grows);
                }
                most
            }
            Rule::Default { value, .. } => self.in_loops(|walker| walker.expression(value)),
        });
        self.scopes.pop();

        let steps = chain(reference).steps.len();
        self.definitions.push(Definition {
            kind,
            path: constant_name(reference),
            offset: offset(reference),
            deepest: self.deepest,
            grows: grows.saturating_add(steps as u64),
            uses: std::mem::take(&mut self.uses),
        });
    }

    /// The parts of a head that are evaluated inside the body.
    fn head(&mut self, head: &'m RuleHead) -> u64 {
        let (reference, value) = match head {
            RuleHead::Compr { refr, assign, .. } | RuleHead::Func { refr, assign, .. } => {
                (refr, self.assigned(assign.as_ref()))
            }
            RuleHead::Set { refr, key, .. } => (
                refr,
                key.as_ref()
                    .map_or(0, |key| self.expression(key).saturating_add(1)),
            ),
        };
        for index in chain(reference).steps.iter().filter_map(|part| part.index) {
            self.expression(index);
        }
        value
    }

    fn assigned(&mut self, assign: Option<&'m RuleAssign>) -> u64 {
        assign.map_or(0, |assign| self.expression(&assign.value))
    }

    /// Walks what one query evaluates, and moves all of it below the
    /// query's loops.
    fn in_loops(&mut self, walk: impl FnOnce(&mut Self) -> u64) -> u64 {
        let loops = std::mem::take(&mut self.loops);
        let deepest = std::mem::take(&mut self.deepest);
        let first_use = self.uses.len();
        let grows = walk(self);
        let below = self.loops.saturating_mul(LOOP);
        for used in &mut self.uses[first_use..] {
            used.at = used.at.saturating_add(below);
        }
        self.deepest = deepest.max(self.deepest.saturating_add(below));
        self.loops = loops;
        grows
    }

    /// Walks a query, then what is evaluated once it holds. Returns how much
    /// a value may grow in both.
    fn query(&mut self, query: &'m Query, then: impl FnOnce(&mut Self) -> u64) -> u64 {
        self.in_loops(|walker| {
            let scope = walker.scope_of(query);
            walker.scopes.push(scope);
            let (mut bound, mut other) = (0_u64, 0_u64);
            for statement in &query.stmts {
                let grows = walker.statement(statement);
                if binds(statement) {
                    bound = bound.saturating_add(grows);
                } else {
                    other = other.max(grows);
                }
            }
            let then = then(walker);
            walker.scopes.pop();
            bound.saturating_add(other).saturating_add(then)
        })
    }

    /// The names a query gives a meaning. An alias is followed from its
    /// statement on, so they are resolved in order.
    fn scope_of(&mut self, query: &'m Query) -> HashMap<&'m str, Binding> {
        let mut times: BTreeMap<&str, usize> = BTreeMap::new();
        for name in query.stmts.iter().flat_map(statement_names) {
            *times.entry(name).or_default() += 1;
        }
        let mut scope = HashMap::new();
        for name in times.keys() {
            bind(&mut scope, name);
        }
        self.scopes.push(scope);
        for statement in &query.stmts {
            if let Some((name, value)) = named_value(statement)
                && times.get(name) == Some(&1)
                && section_root(name).is_none()
                && let Some(path) = self.section(value)
                && let Some(scope) = self.scopes.last_mut()
            {
                scope.insert(name, Binding::Alias(path));
            }
        }
        self.scopes.pop().unwrap_or_default()
    }

    fn is_alias(&self, name: &str) -> bool {
        self.scopes
            .last()
            .is_some_and(|scope| matches!(scope.get(name), Some(Binding::Alias(_))))
    }

    fn statement(&mut self, statement: &'m LiteralStmt) -> u64 {
        let mut grows = match &statement.literal {
            Literal::SomeVars { .. } => 0,
            Literal::SomeIn {
                key,
                value,
                collection,
                ..
            } => {
                self.loops += 1;
                self.deepest_of(key.iter().chain([value, collection]))
            }
            Literal::Expr { expr, .. } => match named_value(statement) {
                Some((name, value)) if self.is_alias(name) => {
                    if let Some(path) = self.section(value) {
                        self.found(value, path, Finding::Alias);
                    }
                    self.within(1 + levels(value), 0, value, |walker| {
                        walker.computed_parts(value)
                    })
                }
                _ => self.expression(expr),
            },
            Literal::NotExpr { expr, .. } => self.expression(expr),
            Literal::Every {
                key,
                value,
                domain,
                query,
                ..
            } => {
                let grows = self.expression(domain);
                let mut scope = HashMap::new();
                for name in key.iter().chain([value]) {
                    bind(&mut scope, name.text());
                }
                self.scopes.push(scope);
                let inside = self.within(1, QUERY, domain, |walker| walker.query(query, |_| 0));
                self.scopes.pop();
                grows.saturating_add(inside)
            }
        };
        for modifier in &statement.with_mods {
            let added = self.modifier(&modifier.refr, &modifier.r#as);
            grows = grows.saturating_add(added);
        }
        grows
    }

    /// Walks `with <target> as <value>`.
    fn modifier(&mut self, target: &'m ExprRef, value: &'m ExprRef) -> u64 {
        let first_use = self.uses.len();
        let grows = self.expression(value);
        let section = self.section(target);
        let replaced = match &section {
            Some(path) => {
                self.expression(target);
                match own_name(path, self.package) {
                    Some(name) => name,
                    None => return grows,
                }
            }
            None => constant_name(target),
        };
        let uses = self.uses[first_use..]
            .iter()
            .map(|used| Use {
                path: used.path.clone(),
                at: 0,
            })
            .collect();
        self.definitions.push(Definition {
            kind: DefinitionKind::Replacement,
            path: replaced,
            offset: offset(target),
            deepest: 0,
            grows: 0,
            uses,
        });
        // The value may itself be the name of a function.
        if self.section(value).is_none()
            && let Some(name) = root_name(chain(value).root)
            && !self.is_local(name)
        {
            self.calls.push(Call {
                offset: offset(value),
                path: constant_name(value),
                in_package: false,
                first: None,
            });
        }
        grows
    }

    /// Goes `expressions` levels down, and `share` for what they do beside
    /// being expressions.
    fn within(
        &mut self,
        expressions: u32,
        share: u64,
        expression: &Expr,
        walk: impl FnOnce(&mut Self) -> u64,
    ) -> u64 {
        let (at, depth) = (self.at, self.depth);
        self.at = at
            .saturating_add(share)
            .saturating_add(u64::from(expressions).saturating_mul(EXPRESSION));
        self.depth = depth.saturating_add(expressions);
        self.deepest = self.deepest.max(self.at);
        let grows = if self.depth > EXPRESSION_DEPTH {
            self.findings
                .push((offset(expression), Finding::TooDeep(TooDeep::Nesting)));
            0
        } else {
            walk(self)
        };
        (self.at, self.depth) = (at, depth);
        grows
    }

    /// Walks an expression that is used as a value. Returns how much deeper
    /// the value may be than the deepest one it is made of.
    fn expression(&mut self, expression: &'m Expr) -> u64 {
        if let Some(path) = self.section(expression) {
            self.found(expression, path, Finding::Read);
            return self.within(levels(expression), 0, expression, |walker| {
                walker.computed_parts(expression)
            });
        }
        match expression {
            Expr::String { .. }
            | Expr::RawString { .. }
            | Expr::Number { .. }
            | Expr::Bool { .. }
            | Expr::Null { .. } => self.within(1, 0, expression, |_| 0),
            Expr::Var { .. } | Expr::RefDot { .. } | Expr::RefBrack { .. } => {
                self.within(levels(expression), 0, expression, |walker| {
                    walker.reference(expression)
                })
            }
            Expr::Array { items, .. } | Expr::Set { items, .. } => {
                self.within(1, 0, expression, |walker| {
                    walker.deepest_of(items.iter()).saturating_add(1)
                })
            }
            Expr::Object { fields, .. } => self.within(1, 0, expression, |walker| {
                walker
                    .deepest_of(fields.iter().flat_map(|(_, key, value)| [key, value]))
                    .saturating_add(1)
            }),
            Expr::ArrayCompr { term, query, .. } | Expr::SetCompr { term, query, .. } => self
                .within(1, QUERY, expression, |walker| {
                    walker
                        .query(query, |walker| walker.expression(term))
                        .saturating_add(1)
                }),
            Expr::ObjectCompr {
                key, value, query, ..
            } => self.within(1, QUERY, expression, |walker| {
                walker
                    .query(query, |walker| walker.deepest_of([key, value]))
                    .saturating_add(1)
            }),
            Expr::Call { fcn, params, .. } => self.within(1, CALL, expression, |walker| {
                walker.called(fcn, params.first().map(|first| &**first));
                walker
                    .deepest_of(params.iter())
                    .saturating_add(BUILTIN_VALUE_DEPTH)
            }),
            Expr::UnaryExpr { expr, .. } => {
                self.within(1, 0, expression, |walker| walker.expression(expr))
            }
            Expr::BinExpr { lhs, rhs, .. }
            | Expr::BoolExpr { lhs, rhs, .. }
            | Expr::ArithExpr { lhs, rhs, .. }
            | Expr::AssignExpr { lhs, rhs, .. } => {
                self.within(1, 0, expression, |walker| walker.deepest_of([lhs, rhs]))
            }
            Expr::Membership {
                key,
                value,
                collection,
                ..
            } => self.within(1, 0, expression, |walker| {
                walker.deepest_of(key.iter().chain([value, collection]))
            }),
        }
    }

    fn deepest_of(&mut self, expressions: impl IntoIterator<Item = &'m ExprRef>) -> u64 {
        expressions
            .into_iter()
            .fold(0, |most, next| most.max(self.expression(next)))
    }

    /// Walks a reference that is not a path under `input` or `data`.
    fn reference(&mut self, expression: &'m Expr) -> u64 {
        let chain = chain(expression);
        let grows = match root_name(chain.root) {
            Some(name) => {
                if !self.is_local(name) {
                    self.used(constant_name(expression));
                }
                0
            }
            None => self.expression(chain.root),
        };
        self.indexes(&chain);
        grows
    }

    /// Notes that something defined or built in is used by name.
    fn used(&mut self, path: Vec<String>) {
        self.uses.push(Use { path, at: self.at });
    }

    /// Walks the name of a function where it is called. A function is found
    /// by its name whatever the query calls its own values.
    fn called(&mut self, function: &'m ExprRef, first: Option<&'m Expr>) {
        let chain = chain(function);
        let section = match root_name(chain.root) {
            Some(name) if section_root(name).is_some() || self.imports.contains_key(name) => {
                self.path_of(&chain, |walker, name| walker.global_path(name))
            }
            _ => None,
        };
        let in_package = section.is_some();
        let path = match section {
            Some(path) => {
                let name = own_name(&path, self.package);
                self.found(function, path, Finding::Read);
                name
            }
            None => {
                let name = constant_name(function);
                self.used(name.clone());
                Some(name)
            }
        };
        self.indexes(&chain);
        // Without a name of its own, the path was refused as one.
        if let Some(path) = path {
            self.calls.push(Call {
                offset: offset(function),
                path,
                in_package,
                first,
            });
        }
    }

    /// Walks the computed indexes of a reference. Each may loop over what it
    /// indexes.
    fn indexes(&mut self, chain: &Chain<'m>) {
        for index in chain.steps.iter().filter_map(|part| part.index) {
            self.loops += 1;
            self.expression(index);
        }
    }

    /// Walks what a path under `input` or `data` is computed from. Returns
    /// how much deeper than the path's own value the result may be.
    fn computed_parts(&mut self, expression: &'m Expr) -> u64 {
        let chain = chain(expression);
        self.indexes(&chain);
        let Expr::Call { params, .. } = chain.root else {
            return 0;
        };
        self.within(1, CALL, expression, |walker| {
            walker.used(OBJECT_GET.map(str::to_owned).to_vec());
            let [container, key, default] = params.as_slice() else {
                return 0;
            };
            if let Some(path) = walker.section(container) {
                walker.object_gets.push((offset(container), path));
            }
            let levels = levels(container);
            let grows = walker.within(levels, 0, container, |walker| {
                walker.computed_parts(container)
            });
            walker.expression(key);
            grows.max(walker.expression(default))
        })
    }

    /// Notes a path under `input` or `data`, and that the rule's own name is
    /// used when it is one.
    fn found(&mut self, expression: &Expr, path: Path, finding: fn(Path) -> Finding) {
        if let Some(name) = own_name(&path, self.package) {
            self.used(name);
        }
        self.findings.push((offset(expression), finding(path)));
    }

    /// The path an expression is, when it is one under `input` or `data`.
    fn section(&self, expression: &Expr) -> Option<Path> {
        self.path_of(&chain(expression), Self::named_path)
    }

    fn path_of(
        &self,
        chain: &Chain<'_>,
        named: impl Fn(&Self, &str) -> Option<Path>,
    ) -> Option<Path> {
        let mut path = match chain.root {
            Expr::Var { span, .. } => named(self, span.text())?,
            Expr::Call { fcn, params, .. } => self.object_get(fcn, params)?,
            _ => return None,
        };
        path.steps
            .extend(chain.steps.iter().map(|part| part.step.clone()));
        Some(path)
    }

    fn named_path(&self, name: &str) -> Option<Path> {
        for scope in self.scopes.iter().rev() {
            match scope.get(name) {
                Some(Binding::Local) => return None,
                Some(Binding::Alias(path)) => return Some(path.clone()),
                None => {}
            }
        }
        self.global_path(name)
    }

    fn global_path(&self, name: &str) -> Option<Path> {
        match section_root(name) {
            Some(root) => Some(Path {
                root,
                steps: Vec::new(),
            }),
            None => self.imports.get(name).cloned(),
        }
    }

    fn is_local(&self, name: &str) -> bool {
        self.scopes.iter().any(|scope| scope.contains_key(name))
    }

    /// The path `object.get(<path>, <key or keys>, <default>)` reads.
    fn object_get(&self, function: &Expr, params: &[ExprRef]) -> Option<Path> {
        if self.own_object || constant_name(function) != OBJECT_GET {
            return None;
        }
        let [container, key, _] = params else {
            return None;
        };
        let mut path = self.section(container)?;
        match &**key {
            Expr::Array { items, .. } => path.steps.extend(items.iter().map(|item| step(item))),
            key => path.steps.push(step(key)),
        }
        Some(path)
    }
}

/// The name a path under `data` has inside `package`, when every part up to
/// and including the first of the name is a literal.
pub(crate) fn own_name(path: &Path, package: &[&str]) -> Option<Vec<String>> {
    if path.root != Root::Data {
        return None;
    }
    let (inside, name) = path.steps.split_at_checked(package.len())?;
    let own = inside
        .iter()
        .zip(package)
        .all(|(step, part)| matches!(step, Step::Name(name) if name == part));
    let name = literal_names(name.iter());
    (own && !name.is_empty()).then_some(name)
}

/// The names a path starts with, up to its first computed part.
fn literal_names<'s>(steps: impl Iterator<Item = &'s Step>) -> Vec<String> {
    steps
        .map_while(|step| match step {
            Step::Name(name) => Some(name.clone()),
            Step::Computed => None,
        })
        .collect()
}

fn chain(mut expression: &Expr) -> Chain<'_> {
    let mut steps = Vec::new();
    loop {
        match expression {
            Expr::RefDot { refr, field, .. } => {
                steps.push(Part {
                    step: Step::Name(field.0.text().to_owned()),
                    index: None,
                });
                expression = refr;
            }
            Expr::RefBrack { refr, index, .. } => {
                let step = step(index);
                let index = (step == Step::Computed).then_some(index);
                steps.push(Part { step, index });
                expression = refr;
            }
            root => {
                steps.reverse();
                return Chain { root, steps };
            }
        }
    }
}

fn step(index: &Expr) -> Step {
    match index {
        Expr::String { value, .. } | Expr::RawString { value, .. } => match value.as_string() {
            Ok(name) => Step::Name(name.to_string()),
            Err(_) => Step::Computed,
        },
        _ => Step::Computed,
    }
}

/// The name of a rule, function or builtin, up to its first computed part.
fn constant_name(reference: &Expr) -> Vec<String> {
    let chain = chain(reference);
    let mut name = Vec::from_iter(root_name(chain.root).map(str::to_owned));
    if !name.is_empty() {
        name.extend(literal_names(chain.steps.iter().map(|part| &part.step)));
    }
    name
}

fn root_name(root: &Expr) -> Option<&str> {
    match root {
        Expr::Var { span, .. } => Some(span.text()),
        _ => None,
    }
}

/// The name an import has when it is not given one.
fn last_name(reference: &Expr) -> Option<&str> {
    match reference {
        Expr::Var { span, .. } => Some(span.text()),
        Expr::RefDot { field, .. } => Some(field.0.text()),
        Expr::RefBrack { index, .. } => match &**index {
            Expr::String { span, .. } | Expr::RawString { span, .. } => Some(span.text()),
            _ => None,
        },
        _ => None,
    }
}

/// How many expressions one inside another a reference is.
fn levels(expression: &Expr) -> u32 {
    u32::try_from(chain(expression).steps.len()).map_or(u32::MAX, |steps| steps.saturating_add(1))
}

/// Where an expression starts.
fn offset(mut expression: &Expr) -> usize {
    loop {
        expression = match expression {
            Expr::RefDot { refr, .. } | Expr::RefBrack { refr, .. } => refr,
            Expr::Call { fcn, .. } => fcn,
            Expr::String { span, .. } | Expr::RawString { span, .. } => {
                return span.start.saturating_sub(1) as usize;
            }
            other => return other.span().start as usize,
        };
    }
}

fn head_reference(rule: &Rule) -> &ExprRef {
    match rule {
        Rule::Spec {
            head:
                RuleHead::Compr { refr, .. } | RuleHead::Set { refr, .. } | RuleHead::Func { refr, .. },
            ..
        }
        | Rule::Default { refr, .. } => refr,
    }
}

fn section_root(name: &str) -> Option<Root> {
    match name {
        "input" => Some(Root::Input),
        "data" => Some(Root::Data),
        _ => None,
    }
}

/// Makes a name the query's own. `input` and `data` keep their meaning
/// whatever a rule binds.
fn bind<'m>(scope: &mut HashMap<&'m str, Binding>, name: &'m str) {
    if section_root(name).is_none() {
        scope.insert(name, Binding::Local);
    }
}

/// The names a pattern binds.
fn pattern_names(pattern: &Expr) -> BTreeSet<&str> {
    let mut names = BTreeSet::new();
    let mut pending = vec![pattern];
    while let Some(pattern) = pending.pop() {
        match pattern {
            Expr::Var { span, .. } => {
                names.insert(span.text());
            }
            Expr::Array { items, .. } | Expr::Set { items, .. } => {
                pending.extend(items.iter().map(|item| &**item));
            }
            Expr::Object { fields, .. } => {
                pending.extend(fields.iter().map(|(_, _, value)| &**value));
            }
            _ => {}
        }
    }
    names
}

/// The names a statement declares in its query.
fn statement_names(statement: &LiteralStmt) -> Vec<&str> {
    match &statement.literal {
        Literal::SomeVars { vars, .. } => vars.iter().map(|name| name.text()).collect(),
        Literal::SomeIn { key, value, .. } => key
            .iter()
            .chain([value])
            .flat_map(|pattern| pattern_names(pattern))
            .collect(),
        Literal::Expr { expr, .. } => match &**expr {
            Expr::AssignExpr {
                op: AssignOp::ColEq,
                lhs,
                ..
            } => pattern_names(lhs).into_iter().collect(),
            _ => Vec::new(),
        },
        Literal::NotExpr { .. } | Literal::Every { .. } => Vec::new(),
    }
}

/// The name and the value of a `name := value` statement.
fn named_value(statement: &LiteralStmt) -> Option<(&str, &ExprRef)> {
    let Literal::Expr { expr, .. } = &statement.literal else {
        return None;
    };
    let Expr::AssignExpr {
        op: AssignOp::ColEq,
        lhs,
        rhs,
        ..
    } = &**expr
    else {
        return None;
    };
    Some((root_name(lhs)?, rhs))
}

/// Whether a later statement can use a value this one made.
fn binds(statement: &LiteralStmt) -> bool {
    match &statement.literal {
        Literal::SomeIn { .. } | Literal::Every { .. } => true,
        Literal::Expr { expr, .. } => {
            matches!(&**expr, Expr::AssignExpr { .. } | Expr::Call { .. })
        }
        Literal::SomeVars { .. } | Literal::NotExpr { .. } => false,
    }
}
