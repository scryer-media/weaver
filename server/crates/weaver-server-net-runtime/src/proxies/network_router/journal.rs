// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The built-in router's log. Lines come from differences between two
//! redacted reports, so a steady router writes nothing, and no address,
//! destination, router hash, source URL or key can reach a line.
use std::time::{Duration, Instant};
use tokio::sync::watch;
use weaver_i2p_router::{
    Generation,
    driver::{AddressEvents, Diagnostics, SeedPass, State, Transports},
};

/// Aggregate tunnel and link lines are written at most this often.
const DETAIL_EVERY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Line {
    State(State),
    Reachability { published: bool, hidden: bool },
    Transports(Transports),
    Relay(bool),
    Addresses { created: u64, retired: u64 },
    Published(u64),
    Seed(SeedPass),
    Detail(Detail),
}

/// Tunnel pool and link counts, written at DEBUG.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Detail {
    attempted: u64,
    success: u64,
    timeout: u64,
    rejected: u64,
    other_errors: u64,
    inbound: usize,
    outbound: usize,
    pending: usize,
    tcp_links: usize,
    udp_links: usize,
}

/// The part of a report the log reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct View {
    generation: Generation,
    state: State,
    inbound: bool,
    outbound_only: bool,
    transports: Transports,
    relay: bool,
    addresses: AddressEvents,
    /// Reseed passes finished in this process.
    passes: u64,
    last_seed: Option<SeedPass>,
    detail: Detail,
}

impl View {
    fn of(report: &Diagnostics) -> Self {
        Self {
            generation: report.generation,
            state: report.state,
            inbound: report.inbound,
            outbound_only: report.outbound_only,
            transports: report.transports,
            relay: report.settings.relay.is_some(),
            addresses: report.addresses,
            passes: report
                .bootstrap
                .succeeded
                .saturating_add(report.bootstrap.failed),
            last_seed: report.last_seed,
            detail: Detail::of(report),
        }
    }
}

impl Detail {
    fn of(report: &Diagnostics) -> Self {
        let b = report.builds;
        Self {
            attempted: b.attempted,
            success: b.success,
            timeout: b.timeout,
            rejected: b.rejected,
            other_errors: b.other_errors,
            inbound: b.inbound,
            outbound: b.outbound,
            pending: b.pending,
            tcp_links: report.tcp_links,
            udp_links: report.udp_links,
        }
    }
}

#[derive(Default)]
struct Journal {
    generation: Option<Generation>,
    state: Option<State>,
    reach: Option<(bool, bool)>,
    transports: Option<Transports>,
    relay: Option<bool>,
    addresses: AddressEvents,
    passes: u64,
    detail: Option<(Detail, Instant)>,
}

impl Journal {
    fn observe(&mut self, report: &View, now: Instant, lines: &mut Vec<Line>) {
        // Each generation counts from zero and is logged as a new router.
        if self.generation != Some(report.generation) {
            *self = Self {
                generation: Some(report.generation),
                ..Self::default()
            };
        }
        if self.state.replace(report.state) != Some(report.state) {
            lines.push(Line::State(report.state));
        }
        let reach = (report.inbound, report.outbound_only);
        if self.reach.replace(reach) != Some(reach) {
            lines.push(Line::Reachability {
                published: reach.0,
                hidden: reach.1,
            });
        }
        if self.transports.replace(report.transports) != Some(report.transports) {
            lines.push(Line::Transports(report.transports));
        }
        let relay = report.relay;
        if self.relay.replace(relay) != Some(relay) {
            lines.push(Line::Relay(relay));
        }
        let seen = report.addresses;
        let base = self.addresses;
        if seen.created != base.created || seen.retired != base.retired {
            lines.push(Line::Addresses {
                created: seen.created.saturating_sub(base.created),
                retired: seen.retired.saturating_sub(base.retired),
            });
        }
        if seen.published > base.published {
            lines.push(Line::Published(seen.published - base.published));
        }
        self.addresses = seen;
        let passes = report.passes;
        if passes != self.passes {
            if let Some(pass) = report.last_seed.filter(|_| passes > self.passes) {
                lines.push(Line::Seed(pass));
            }
            self.passes = passes;
        }
        let detail = report.detail;
        let due = match self.detail {
            None => true,
            Some((last, at)) => last != detail && now.duration_since(at) >= DETAIL_EVERY,
        };
        if due {
            self.detail = Some((detail, now));
            lines.push(Line::Detail(detail));
        }
    }
}

fn write(line: Line) {
    match line {
        Line::State(state) => tracing::info!(?state, "built-in I2P router state changed"),
        Line::Reachability { published, hidden } => tracing::info!(
            published,
            hidden,
            "built-in I2P router reachability decided"
        ),
        Line::Transports(t) => tracing::info!(
            ntcp2 = t.ntcp2,
            ssu2 = t.ssu2,
            "built-in I2P router transports changed"
        ),
        Line::Relay(on) => tracing::info!(on, "built-in I2P router relay changed"),
        Line::Addresses { created, retired } => {
            tracing::info!(created, retired, "built-in I2P router addresses changed")
        }
        Line::Published(count) => {
            tracing::info!(count, "built-in I2P router published lease sets")
        }
        Line::Seed(pass) => {
            let s = pass.report.skipped;
            tracing::info!(
                succeeded = pass.succeeded,
                tried = pass.report.tried,
                productive = pass.report.productive,
                imported = pass.imported,
                skipped_malformed = s.malformed,
                skipped_network = s.network,
                skipped_age = s.age,
                skipped_name = s.name,
                skipped_refused = s.refused,
                "built-in I2P router reseed pass"
            )
        }
        Line::Detail(d) => tracing::debug!(
            builds_attempted = d.attempted,
            builds_succeeded = d.success,
            builds_timed_out = d.timeout,
            builds_rejected = d.rejected,
            builds_other = d.other_errors,
            inbound_tunnels = d.inbound,
            outbound_tunnels = d.outbound,
            pending_builds = d.pending,
            tcp_links = d.tcp_links,
            udp_links = d.udp_links,
            "built-in I2P router tunnels and links"
        ),
    }
}

/// Write the router's log until its reports end.
pub(crate) async fn follow(status: &mut watch::Receiver<Diagnostics>) {
    follow_views(status, View::of, write).await
}

async fn follow_views<T>(
    status: &mut watch::Receiver<T>,
    view: impl Fn(&T) -> View,
    mut write: impl FnMut(Line),
) {
    let mut journal = Journal::default();
    let mut lines = Vec::new();
    loop {
        let view = view(&status.borrow_and_update());
        journal.observe(&view, Instant::now(), &mut lines);
        lines.drain(..).for_each(&mut write);
        if status.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view() -> View {
        View {
            generation: Generation(1),
            state: State::Bootstrapping,
            inbound: false,
            outbound_only: true,
            transports: Transports {
                ntcp2: false,
                ssu2: true,
            },
            relay: false,
            addresses: AddressEvents::default(),
            passes: 0,
            last_seed: None,
            detail: Detail {
                attempted: 0,
                success: 0,
                timeout: 0,
                rejected: 0,
                other_errors: 0,
                inbound: 0,
                outbound: 0,
                pending: 0,
                tcp_links: 0,
                udp_links: 0,
            },
        }
    }

    fn lines(journal: &mut Journal, report: &View, now: Instant) -> Vec<Line> {
        let mut out = Vec::new();
        journal.observe(report, now, &mut out);
        out
    }

    #[test]
    fn a_change_writes_one_line_and_a_steady_router_writes_none() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        // The first report states everything once.
        assert_eq!(lines(&mut journal, &report, now).len(), 5);
        for n in 1..=120 {
            let at = now + Duration::from_secs(n);
            assert_eq!(lines(&mut journal, &report, at), []);
        }
        report.state = State::Ready;
        assert_eq!(
            lines(&mut journal, &report, now + Duration::from_secs(121)),
            [Line::State(State::Ready)]
        );
        report.addresses.created = 1;
        report.addresses.published = 1;
        assert_eq!(
            lines(&mut journal, &report, now + Duration::from_secs(122)),
            [
                Line::Addresses {
                    created: 1,
                    retired: 0
                },
                Line::Published(1)
            ]
        );
        assert_eq!(
            lines(&mut journal, &report, now + Duration::from_secs(123)),
            []
        );
    }

    #[tokio::test]
    async fn the_log_ends_when_the_router_drops_its_reports() {
        let (tx, mut rx) = watch::channel(view());
        let mut written = Vec::new();
        tx.send_modify(|v| v.state = State::Ready);
        drop(tx);
        follow_views(&mut rx, |v| *v, |line| written.push(line)).await;
        assert_eq!(written.len(), 5);
        assert_eq!(written[0], Line::State(State::Ready));
    }

    #[test]
    fn an_address_opened_published_and_retired_writes_one_line_each() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        lines(&mut journal, &report, now);
        report.addresses.created = 1;
        assert_eq!(
            lines(&mut journal, &report, now),
            [Line::Addresses {
                created: 1,
                retired: 0
            }]
        );
        report.addresses.published = 1;
        assert_eq!(lines(&mut journal, &report, now), [Line::Published(1)]);
        report.addresses.retired = 1;
        assert_eq!(
            lines(&mut journal, &report, now),
            [Line::Addresses {
                created: 0,
                retired: 1
            }]
        );
        assert_eq!(lines(&mut journal, &report, now), []);
    }

    #[test]
    fn a_new_generation_that_reaches_the_same_counts_still_writes_them() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        let pass = SeedPass {
            succeeded: true,
            imported: 70,
            report: Default::default(),
        };
        report.addresses.created = 1;
        report.addresses.published = 1;
        report.passes = 1;
        report.last_seed = Some(pass);
        lines(&mut journal, &report, now);
        assert_eq!(lines(&mut journal, &report, now), []);
        // The next generation counts from zero to the same numbers.
        report.generation = Generation(2);
        let written = lines(&mut journal, &report, now);
        for line in [
            Line::Addresses {
                created: 1,
                retired: 0,
            },
            Line::Published(1),
            Line::Seed(pass),
        ] {
            assert!(written.contains(&line), "{line:?} in {written:?}");
        }
        assert_eq!(lines(&mut journal, &report, now), []);
    }

    #[test]
    fn a_reseed_pass_writes_its_result_once() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        lines(&mut journal, &report, now);
        let pass = SeedPass {
            succeeded: true,
            imported: 70,
            report: Default::default(),
        };
        report.passes = 1;
        report.last_seed = Some(pass);
        assert_eq!(lines(&mut journal, &report, now), [Line::Seed(pass)]);
        assert_eq!(lines(&mut journal, &report, now), []);
    }

    #[test]
    fn tunnel_and_link_counts_are_written_at_most_once_a_minute() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        lines(&mut journal, &report, now);
        for n in 1..60 {
            report.detail.tcp_links = n;
            let at = now + Duration::from_secs(n as u64);
            assert_eq!(lines(&mut journal, &report, at), []);
        }
        let at = now + DETAIL_EVERY;
        assert!(matches!(
            lines(&mut journal, &report, at).as_slice(),
            [Line::Detail(d)] if d.tcp_links == 59
        ));
        // Unchanged counts are not written again however long it waits.
        assert_eq!(lines(&mut journal, &report, at + DETAIL_EVERY * 10), []);
    }
}
