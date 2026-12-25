// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![feature(rustc_private)]
// The compiler's lint declaration fills the rest of its fields by default.
#![feature(default_field_values)]

extern crate rustc_errors;
extern crate rustc_hir;
extern crate rustc_middle;
extern crate rustc_span;

use rustc_errors::{Diag, DiagDecorator};
use rustc_hir::def::{DefKind, Res};
use rustc_hir::{Expr, ExprKind};
use rustc_lint::{LateContext, LateLintPass, LintContext};
use rustc_middle::ty::{self, TyCtxt};
use rustc_span::Span;
use rustc_span::def_id::{DefId, LOCAL_CRATE};

dylint_linting::declare_late_lint! {
    /// ### What it does
    ///
    /// Refuses a call to, or a use as a value of, a `serde_json` function
    /// that reads or writes JSON text. Its types, `json!`, `from_value` and
    /// `to_value` are not refused, nor is what another crate's macro writes.
    ///
    /// ### Why is this bad?
    ///
    /// `weaver_json` chooses what reads and writes on each target, bounds
    /// nesting and types the errors. A direct call has none of that.
    ///
    /// ### Example
    ///
    /// ```rust,ignore
    /// let settings: Settings = serde_json::from_str(&text)?;
    /// ```
    ///
    /// Use instead:
    ///
    /// ```rust,ignore
    /// let settings: Settings = weaver_json::from_str(&text)?;
    /// ```
    pub DIRECT_JSON,
    Deny,
    "JSON read or written with `serde_json` directly"
}

const MESSAGE: &str = "this reads or writes JSON with `serde_json` directly; use `weaver_json`'s \
                       function of the same name";

// The crates that may: the module that owns JSON, and developer tooling.
const EXEMPT_CRATES: [&str; 2] = ["weaver_json", "xtask"];

const FUNCTIONS: [&str; 9] = [
    "from_str",
    "from_slice",
    "from_reader",
    "to_string",
    "to_string_pretty",
    "to_vec",
    "to_vec_pretty",
    "to_writer",
    "to_writer_pretty",
];

const METHODS: [(&str, &str); 6] = [
    ("Serializer", "new"),
    ("Serializer", "pretty"),
    ("Serializer", "with_formatter"),
    ("Deserializer", "from_str"),
    ("Deserializer", "from_slice"),
    ("Deserializer", "from_reader"),
];

impl<'tcx> LateLintPass<'tcx> for DirectJson {
    // Every one of them is named by a path, called or passed as a value.
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        let ExprKind::Path(ref path) = expr.kind else {
            return;
        };
        let Res::Def(kind, function) = cx.qpath_res(path, expr.hir_id) else {
            return;
        };
        if !reads_or_writes(cx.tcx, kind, function)
            || from_another_crates_macro(expr.span)
            || EXEMPT_CRATES.contains(&cx.tcx.crate_name(LOCAL_CRATE).as_str())
        {
            return;
        }
        cx.emit_span_lint(
            DIRECT_JSON,
            expr.span.source_callsite(),
            DiagDecorator(|diag: &mut Diag<'_>| {
                diag.primary_message(MESSAGE);
            }),
        );
    }
}

fn reads_or_writes(tcx: TyCtxt<'_>, kind: DefKind, function: DefId) -> bool {
    if tcx.crate_name(function.krate).as_str() != "serde_json" {
        return false;
    }
    match kind {
        DefKind::Fn => FUNCTIONS.contains(&tcx.item_name(function).as_str()),
        DefKind::AssocFn => {
            let owner = tcx.parent(function);
            if !matches!(tcx.def_kind(owner), DefKind::Impl { of_trait: false }) {
                return false;
            }
            let ty::Adt(owner, _) = *tcx.type_of(owner).skip_binder().kind() else {
                return false;
            };
            METHODS.contains(&(
                tcx.item_name(owner.did()).as_str(),
                tcx.item_name(function).as_str(),
            ))
        }
        _ => false,
    }
}

fn from_another_crates_macro(span: Span) -> bool {
    span.ctxt()
        .outer_expn_data()
        .macro_def_id
        .is_some_and(|id| !id.is_local())
}

#[test]
fn ui() {
    dylint_testing::ui_test_examples(env!("CARGO_PKG_NAME"));
}
