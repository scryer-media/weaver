// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bounds how deep the stack goes when a rule is evaluated.
//!
//! Regorus recurses once per nested expression, query, loop, call and rule,
//! with no bound of its own on most of them, and a stack that runs out ends
//! the process. A rule therefore has a budget. Every level it nests takes a
//! share, and a level that needs more stack takes a larger one, so a mix of
//! levels is held to the same amount of stack as many of one kind.

use std::collections::BTreeMap;

/// What one rule may spend from its outermost expression to its deepest one.
pub(crate) const BUDGET: u64 = 1_000_000;

/// The share of a level of which a rule may nest `bound`.
pub(crate) const fn share(bound: u64) -> u64 {
    BUDGET / bound
}

/// One expression inside another.
pub(crate) const EXPRESSION: u64 = share(141);
/// A call, beside the expression it is.
pub(crate) const CALL: u64 = share(65);
/// The query of a comprehension or of an `every` statement.
pub(crate) const QUERY: u64 = share(40);
/// A loop: the rest of its query runs inside it.
pub(crate) const LOOP: u64 = share(42);
/// The body of a function.
const FUNCTION: u64 = share(27);
/// The body of a rule.
const RULE: u64 = share(21);

/// How deep a rule may nest the value it builds. Comparing, copying and
/// dropping a value recurse into it.
const VALUE_DEPTH: u64 = 382;

/// What a definition stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefinitionKind {
    Rule,
    Function,
    /// A `with` modifier that puts another function in this one's place.
    Replacement,
}

impl DefinitionKind {
    fn level(self) -> u64 {
        match self {
            Self::Rule => RULE,
            Self::Function => FUNCTION,
            Self::Replacement => 0,
        }
    }
}

/// One definition of a rule or function.
#[derive(Debug)]
pub(crate) struct Definition {
    pub(crate) kind: DefinitionKind,
    /// The constant part of its name.
    pub(crate) path: Vec<String>,
    pub(crate) offset: usize,
    /// The deepest point inside it, in shares.
    pub(crate) deepest: u64,
    /// How much deeper its value may be than the deepest value it uses.
    pub(crate) grows: u64,
    pub(crate) uses: Vec<Use>,
}

/// A name a definition reads or calls.
#[derive(Debug, Clone)]
pub(crate) struct Use {
    pub(crate) path: Vec<String>,
    /// How deep inside the definition, in shares.
    pub(crate) at: u64,
}

/// What of a rule goes too deep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TooDeep {
    /// A rule or function uses itself.
    Cycle,
    /// Its expressions and queries.
    Nesting,
    /// The value it builds.
    Value,
    /// A regular expression.
    Pattern,
}

/// A point in the graph of who uses whom. A name such as `a.b` has two: its
/// own definitions, and those together with everything defined below it,
/// which is what reading `a.b` evaluates.
#[derive(Default)]
struct Vertex {
    /// Definitions made at exactly this name.
    definitions: Vec<usize>,
    below: Vec<usize>,
}

struct Graph<'d> {
    definitions: &'d [Definition],
    vertices: Vec<Vertex>,
    /// The vertex of a name's own definitions. The one that also has
    /// everything below it comes next.
    names: BTreeMap<&'d [String], usize>,
}

impl<'d> Graph<'d> {
    fn new(definitions: &'d [Definition]) -> Self {
        let mut graph = Self {
            definitions,
            vertices: Vec::new(),
            names: BTreeMap::new(),
        };
        for (index, definition) in definitions.iter().enumerate() {
            if let Some(own) = graph.vertex(&definition.path) {
                graph.vertices[own].definitions.push(index);
            }
        }
        graph
    }

    /// The vertex of a name, made together with those of every name above it.
    fn vertex(&mut self, path: &'d [String]) -> Option<usize> {
        let mut above = None;
        for length in 1..=path.len() {
            let name = &path[..length];
            let own = match self.names.get(name) {
                Some(own) => *own,
                None => {
                    let own = self.vertices.len();
                    self.vertices.push(Vertex::default());
                    self.vertices.push(Vertex {
                        definitions: Vec::new(),
                        below: vec![own],
                    });
                    if let Some(above) = above {
                        let above: usize = above;
                        self.vertices[above + 1].below.push(own + 1);
                    }
                    self.names.insert(name, own);
                    own
                }
            };
            above = Some(own);
        }
        above
    }

    /// What reading or calling a name evaluates: everything at and below it,
    /// and what is defined at a name above it.
    fn used(&self, path: &[String]) -> impl Iterator<Item = usize> {
        (1..=path.len()).filter_map(move |length| {
            let own = *self.names.get(&path[..length])?;
            Some(if length == path.len() { own + 1 } else { own })
        })
    }

    fn successors(&self, vertex: usize) -> Vec<usize> {
        let vertex = &self.vertices[vertex];
        let mut successors = vertex.below.clone();
        for definition in &vertex.definitions {
            for used in &self.definitions[*definition].uses {
                successors.extend(self.used(&used.path));
            }
        }
        successors
    }
}

/// How deep evaluating something goes, and how much its value may grow.
#[derive(Debug, Clone, Copy, Default)]
struct Depth {
    shares: u64,
    grows: u64,
}

impl Depth {
    fn max(self, other: Self) -> Self {
        Self {
            shares: self.shares.max(other.shares),
            grows: self.grows.max(other.grows),
        }
    }
}

/// Finds a definition that is part of a cycle, or whose evaluation goes past
/// the budget.
pub(crate) fn check(definitions: &[Definition]) -> Result<(), (TooDeep, usize)> {
    let graph = Graph::new(definitions);
    let count = graph.vertices.len();
    let mut waiting = vec![0_usize; count];
    let mut users = vec![Vec::new(); count];
    for (vertex, waiting) in waiting.iter_mut().enumerate() {
        let successors = graph.successors(vertex);
        *waiting = successors.len();
        for successor in successors {
            users[successor].push(vertex);
        }
    }

    // A vertex is settled once everything it uses is.
    let mut settled = vec![None; count];
    let mut ready: Vec<usize> = (0..count).filter(|vertex| waiting[*vertex] == 0).collect();
    while let Some(vertex) = ready.pop() {
        settled[vertex] = Some(settle(&graph, vertex, &settled)?);
        for user in &users[vertex] {
            waiting[*user] -= 1;
            if waiting[*user] == 0 {
                ready.push(*user);
            }
        }
    }
    match cycle(&graph, &users, &settled) {
        Some(offset) => Err((TooDeep::Cycle, offset)),
        None => Ok(()),
    }
}

fn settle(
    graph: &Graph<'_>,
    vertex: usize,
    settled: &[Option<Depth>],
) -> Result<Depth, (TooDeep, usize)> {
    let deepest = |vertices: &mut dyn Iterator<Item = usize>| {
        vertices
            .filter_map(|vertex| settled[vertex])
            .fold(Depth::default(), Depth::max)
    };
    let vertex = &graph.vertices[vertex];
    let mut depth = deepest(&mut vertex.below.iter().copied());
    for index in &vertex.definitions {
        let definition = &graph.definitions[*index];
        let mut shares = definition.deepest;
        let mut grows = definition.grows;
        for used in &definition.uses {
            let inside = deepest(&mut graph.used(&used.path));
            shares = shares.max(used.at.saturating_add(inside.shares));
            grows = grows.saturating_add(inside.grows);
        }
        let shares = shares.saturating_add(definition.kind.level());
        if shares > BUDGET {
            return Err((TooDeep::Nesting, definition.offset));
        }
        if grows > VALUE_DEPTH {
            return Err((TooDeep::Value, definition.offset));
        }
        depth = depth.max(Depth { shares, grows });
    }
    Ok(depth)
}

/// The first definition on a cycle. What is not settled is on one or leads
/// to one, so those that only lead there are taken away first.
fn cycle(graph: &Graph<'_>, users: &[Vec<usize>], settled: &[Option<Depth>]) -> Option<usize> {
    let mut left: Vec<bool> = settled.iter().map(Option::is_none).collect();
    let mut used_by: Vec<usize> = users.iter().map(Vec::len).collect();
    let mut ready: Vec<usize> = (0..left.len())
        .filter(|vertex| left[*vertex] && used_by[*vertex] == 0)
        .collect();
    while let Some(vertex) = ready.pop() {
        left[vertex] = false;
        for successor in graph.successors(vertex) {
            used_by[successor] -= 1;
            if left[successor] && used_by[successor] == 0 {
                ready.push(successor);
            }
        }
    }
    left.iter()
        .zip(&graph.vertices)
        .filter(|(left, _)| **left)
        .flat_map(|(_, vertex)| &vertex.definitions)
        .map(|index| graph.definitions[*index].offset)
        .min()
}
