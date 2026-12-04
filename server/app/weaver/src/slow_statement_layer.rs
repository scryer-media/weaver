// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The database's slow-statement warning, made short and throttled.
//
// sqlx times every statement and warns about one past the threshold with the
// whole statement text, which for a statement that binds a long id list runs
// to tens of kilobytes. On slow storage that is a line for every statement.
// Its WARN events reach no output (`is_slow_statement` is kept off them);
// this layer sees them instead and writes one short warning a minute in
// their place: the statement's summary, its time, and the statement cut to
// `STATEMENT_CHARS`. The ones it holds back go out at DEBUG, as short.

use std::fmt;
use std::time::Duration;

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::Filtered;
use tracing_subscriber::layer::{Context, Filter};

// sqlx's target for statement logging.
const SQLX_QUERY_TARGET: &str = "sqlx::query";
// How often a slow statement is warned about.
const SLOW_STATEMENT_LOG_INTERVAL: Duration = Duration::from_secs(60);
// How much of a statement's text a line carries.
const STATEMENT_CHARS: usize = 512;

// Whether an event is sqlx's slow-statement warning: its statements log at
// DEBUG, and only a slow one at WARN.
pub(crate) fn is_slow_statement(metadata: &Metadata<'_>) -> bool {
    metadata.is_event()
        && metadata.target() == SQLX_QUERY_TARGET
        && *metadata.level() <= Level::WARN
}

// How many slow statements may wait for the reporting thread; one past that
// is dropped, as the throttle would have held it back.
const SLOW_STATEMENT_QUEUE: usize = 64;

pub(crate) struct SlowStatementLayer {
    // To the thread that writes the short warning. An event raised inside a
    // subscriber's callback is not always dispatched, so the warning is never
    // raised from `on_event` itself.
    out: std::sync::mpsc::SyncSender<SlowStatement>,
}

pub(crate) struct SlowStatementFilter;

impl<S> Filter<S> for SlowStatementFilter {
    fn enabled(&self, metadata: &Metadata<'_>, _ctx: &Context<'_, S>) -> bool {
        is_slow_statement(metadata)
    }

    fn callsite_enabled(&self, metadata: &'static Metadata<'static>) -> Interest {
        if is_slow_statement(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::WARN)
    }
}

// The layer with its filter attached, ready to add to the registry.
pub(crate) fn layer<S>() -> Filtered<SlowStatementLayer, SlowStatementFilter, S>
where
    S: Subscriber + for<'lookup> tracing_subscriber::registry::LookupSpan<'lookup>,
{
    let (out, slow) = std::sync::mpsc::sync_channel::<SlowStatement>(SLOW_STATEMENT_QUEUE);
    // Without its thread the layer drops what it sees.
    let _ = std::thread::Builder::new()
        .name("slow-statements".to_owned())
        .spawn(move || {
            for statement in slow {
                statement.report();
            }
        });
    SlowStatementLayer { out }.with_filter(SlowStatementFilter)
}

impl<S: Subscriber> Layer<S> for SlowStatementLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut statement = SlowStatement::default();
        event.record(&mut statement);
        // The queue holds the short text, not the whole statement.
        statement.text = cut(statement.text.trim(), STATEMENT_CHARS).into_owned();
        // Never blocks the statement's task: a full queue drops this one.
        let _ = self.out.try_send(statement);
    }
}

impl SlowStatement {
    // The short warning, throttled, raised on the reporting thread.
    fn report(self) {
        let Self {
            summary,
            text,
            elapsed_secs,
            rows_affected,
            rows_returned,
        } = self;
        let elapsed_ms = (elapsed_secs * 1000.0) as u64;
        weaver_log_throttle::warn_throttled!(
            every = SLOW_STATEMENT_LOG_INTERVAL,
            elapsed_ms,
            rows_affected,
            rows_returned,
            summary = %summary,
            statement = %text,
            "slow database statement"
        );
    }
}

// `text` cut to at most `chars` characters, marked when cut.
fn cut(text: &str, chars: usize) -> std::borrow::Cow<'_, str> {
    match text.char_indices().nth(chars) {
        Some((end, _)) => format!("{} …", &text[..end]).into(),
        None => text.into(),
    }
}

#[derive(Default)]
struct SlowStatement {
    summary: String,
    text: String,
    elapsed_secs: f64,
    rows_affected: u64,
    rows_returned: u64,
}

impl Visit for SlowStatement {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "summary" => self.summary = value.to_owned(),
            "db.statement" => self.text = value.to_owned(),
            _ => {}
        }
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if field.name() == "elapsed_secs" {
            self.elapsed_secs = value;
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "rows_affected" => self.rows_affected = value,
            "rows_returned" => self.rows_returned = value,
            _ => {}
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_statement_is_cut_and_marked() {
        let long = "x".repeat(STATEMENT_CHARS * 4);
        let shown = cut(&long, STATEMENT_CHARS);
        assert_eq!(shown.chars().count(), STATEMENT_CHARS + 2);
        assert!(shown.ends_with(" …"));
        assert_eq!(cut("SELECT 1", STATEMENT_CHARS), "SELECT 1");
    }

    // sqlx's slow WARN is the one kept from the outputs; its ordinary DEBUG
    // statements and every other target pass.
    #[test]
    fn only_sqlx_warnings_count_as_slow_statements() {
        use tracing::callsite::{DefaultCallsite, Identifier};
        use tracing::metadata::Kind;

        macro_rules! meta {
            ($target:expr, $level:expr) => {{
                static CALLSITE: DefaultCallsite = DefaultCallsite::new(&META);
                static META: Metadata<'static> = Metadata::new(
                    "event",
                    $target,
                    $level,
                    None,
                    None,
                    None,
                    tracing::field::FieldSet::new(&[], Identifier(&CALLSITE)),
                    Kind::EVENT,
                );
                &META
            }};
        }
        assert!(is_slow_statement(meta!("sqlx::query", Level::WARN)));
        assert!(!is_slow_statement(meta!("sqlx::query", Level::DEBUG)));
        assert!(!is_slow_statement(meta!("weaver", Level::WARN)));
    }

    // The outputs' view of events: each event's message, sent on.
    struct Messages(std::sync::Mutex<std::sync::mpsc::Sender<(String, String)>>);

    #[derive(Default)]
    struct Seen {
        message: String,
        statement: String,
    }

    impl Visit for Seen {
        fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
            match field.name() {
                "message" => self.message = format!("{value:?}"),
                "statement" => self.statement = format!("{value:?}"),
                _ => {}
            }
        }
    }

    impl<S: Subscriber> Layer<S> for Messages {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            let mut seen = Seen::default();
            event.record(&mut seen);
            let _ = self.0.lock().unwrap().send((seen.message, seen.statement));
        }
    }

    // The subscriber as `main` builds it: sqlx's own warning is kept from the
    // outputs, and the short one written in its place reaches them.
    #[test]
    fn a_slow_statement_reaches_the_outputs_as_the_short_warning() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;

        let (out, outputs) = std::sync::mpsc::channel();
        let not_slow_statement =
            tracing_subscriber::filter::filter_fn(|metadata| !is_slow_statement(metadata));
        tracing_subscriber::registry()
            .with(Messages(std::sync::Mutex::new(out)).with_filter(not_slow_statement))
            .with(layer())
            .init();

        let long = "SELECT 1 ".repeat(STATEMENT_CHARS);
        tracing::warn!(
            target: "sqlx::query",
            summary = "SELECT 1 …",
            db.statement = long.as_str(),
            rows_affected = 0_u64,
            rows_returned = 1_u64,
            elapsed_secs = 2.5_f64,
            "slow statement: execution time exceeded alert threshold"
        );

        let (message, statement) = outputs.recv().expect("an output record");
        assert_eq!(message, "slow database statement");
        assert!(statement.ends_with(" …"), "{statement}");
        assert_eq!(statement.chars().count(), STATEMENT_CHARS + 2);
    }
}
