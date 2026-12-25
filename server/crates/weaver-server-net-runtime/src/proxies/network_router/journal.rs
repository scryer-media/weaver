// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The built-in router's log. Lines come from differences between two
//! redacted reports, so a steady router writes nothing, and no address,
//! destination, router hash, source URL or key can reach a line.
use std::time::Duration;
use tokio::{sync::watch, time::Instant};
use weaver_i2p_router::{
    Generation,
    driver::{AddressEvents, Diagnostics, SeedPass, SeedPasses, State, Transports},
};

/// Aggregate tunnel and link lines are written at most this often. A
/// change held back by this bound is written when it lapses.
const DETAIL_EVERY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Line {
    State(State),
    Reachability {
        published: bool,
        hidden: bool,
    },
    Transports(Transports),
    Relay(bool),
    Addresses {
        created: u64,
        retired: u64,
    },
    Published(u64),
    Seed {
        number: u64,
        pass: SeedPass,
    },
    /// Passes that finished between two reads of the report and fell out
    /// of the router's kept list before they were written.
    SeedsNotShown(u64),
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
#[derive(Clone, Debug, PartialEq, Eq)]
struct View {
    generation: Generation,
    state: State,
    inbound: bool,
    outbound_only: bool,
    transports: Transports,
    relay: bool,
    addresses: AddressEvents,
    seeds: SeedPasses,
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
            seeds: report.seed_passes.clone(),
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
    /// The number of the last reseed pass written.
    passes: u64,
    /// The counts last written, and when.
    detail: Option<(Detail, Instant)>,
    /// Counts that changed after the last line, held back by the bound.
    held: Option<Detail>,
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
        let seeds = &report.seeds;
        if seeds.count > self.passes {
            let kept = seeds.recent.first().map_or(seeds.count + 1, |p| p.number);
            let lost = kept.saturating_sub(self.passes + 1);
            if lost > 0 {
                lines.push(Line::SeedsNotShown(lost));
            }
            for p in seeds.recent.iter().filter(|p| p.number > self.passes) {
                lines.push(Line::Seed {
                    number: p.number,
                    pass: p.pass,
                });
            }
            self.passes = seeds.count;
        }
        let detail = report.detail;
        match self.detail {
            Some((last, _)) if last == detail => self.held = None,
            Some((_, at)) if now < at + DETAIL_EVERY => self.held = Some(detail),
            _ => self.write_detail(detail, now, lines),
        }
    }
    /// When the held counts are due, if any are held.
    fn due(&self) -> Option<Instant> {
        let (_, at) = self.detail?;
        self.held.map(|_| at + DETAIL_EVERY)
    }
    /// Writes the held counts once their bound has lapsed.
    fn lapse(&mut self, now: Instant, lines: &mut Vec<Line>) {
        if let Some(detail) = self.held
            && self.due().is_some_and(|at| now >= at)
        {
            self.write_detail(detail, now, lines);
        }
    }
    fn write_detail(&mut self, detail: Detail, now: Instant, lines: &mut Vec<Line>) {
        self.detail = Some((detail, now));
        self.held = None;
        lines.push(Line::Detail(detail));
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
        Line::Seed { number, pass } => {
            let s = pass.report.skipped;
            tracing::info!(
                pass = number,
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
        Line::SeedsNotShown(count) => {
            tracing::info!(count, "built-in I2P router reseed passes not shown")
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
        loop {
            tokio::select! {
                changed = status.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    break;
                }
                () = held(journal.due()) => {
                    journal.lapse(Instant::now(), &mut lines);
                    lines.drain(..).for_each(&mut write);
                }
            }
        }
    }
}

/// A timer for held counts. With nothing held there is no timer.
async fn held(due: Option<Instant>) {
    match due {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_i2p_router::driver::{NumberedPass, RECENT_SEED_PASSES};

    fn pass(imported: u64) -> SeedPass {
        SeedPass {
            succeeded: true,
            imported,
            report: Default::default(),
        }
    }

    /// The router's kept list after `count` passes, pass `n` importing `n`.
    fn seeds(count: u64) -> SeedPasses {
        let first = count.saturating_sub(RECENT_SEED_PASSES as u64) + 1;
        SeedPasses {
            count,
            recent: (first..=count)
                .map(|number| NumberedPass {
                    number,
                    pass: pass(number),
                })
                .collect(),
        }
    }

    fn seed(number: u64) -> Line {
        Line::Seed {
            number,
            pass: pass(number),
        }
    }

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
            seeds: SeedPasses::default(),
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
        follow_views(&mut rx, |v| v.clone(), |line| written.push(line)).await;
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
        report.addresses.created = 1;
        report.addresses.published = 1;
        report.seeds = seeds(1);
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
            seed(1),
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
        report.seeds = seeds(1);
        assert_eq!(lines(&mut journal, &report, now), [seed(1)]);
        assert_eq!(lines(&mut journal, &report, now), []);
    }

    #[test]
    fn passes_finished_between_two_reads_each_write_their_line() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        lines(&mut journal, &report, now);
        report.seeds = seeds(1);
        assert_eq!(lines(&mut journal, &report, now), [seed(1)]);
        // Three passes finish before the log reads the report again.
        report.seeds = seeds(4);
        assert_eq!(
            lines(&mut journal, &report, now),
            [seed(2), seed(3), seed(4)]
        );
        assert_eq!(lines(&mut journal, &report, now), []);
    }

    #[test]
    fn a_burst_past_the_kept_list_names_how_many_passes_were_not_shown() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        report.seeds = seeds(2);
        lines(&mut journal, &report, now);
        let kept = RECENT_SEED_PASSES as u64;
        report.seeds = seeds(2 + 5 + kept);
        let written = lines(&mut journal, &report, now);
        let mut expected = vec![Line::SeedsNotShown(5)];
        expected.extend((8..8 + kept).map(seed));
        assert_eq!(written, expected);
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
        assert_eq!(journal.due(), None);
    }

    #[test]
    fn a_steady_router_holds_nothing_and_needs_no_timer() {
        let now = Instant::now();
        let report = view();
        let mut journal = Journal::default();
        lines(&mut journal, &report, now);
        for n in 1..=5 {
            lines(&mut journal, &report, now + DETAIL_EVERY * n);
            assert_eq!(journal.due(), None);
        }
    }

    #[test]
    fn counts_that_change_back_within_the_bound_are_no_longer_held() {
        let now = Instant::now();
        let mut report = view();
        let mut journal = Journal::default();
        lines(&mut journal, &report, now);
        report.detail.udp_links = 2;
        lines(&mut journal, &report, now + Duration::from_secs(1));
        assert_eq!(journal.due(), Some(now + DETAIL_EVERY));
        report.detail.udp_links = 0;
        lines(&mut journal, &report, now + Duration::from_secs(2));
        assert_eq!(journal.due(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn held_counts_are_written_when_the_bound_lapses_without_another_report() {
        let (tx, mut rx) = watch::channel(view());
        let (lines_tx, mut written) = tokio::sync::mpsc::unbounded_channel();
        let start = Instant::now();
        let follow = tokio::spawn(async move {
            follow_views(
                &mut rx,
                |v| v.clone(),
                |line| {
                    let _ = lines_tx.send(line);
                },
            )
            .await
        });
        for _ in 0..5 {
            written.recv().await.unwrap();
        }
        tx.send_modify(|v| v.detail.tcp_links = 3);
        // No further report: the held line is written when the bound lapses.
        let line = written.recv().await.unwrap();
        assert!(
            matches!(line, Line::Detail(d) if d.tcp_links == 3),
            "{line:?}"
        );
        assert!(Instant::now() >= start + DETAIL_EVERY);
        drop(tx);
        follow.await.unwrap();
        assert!(written.recv().await.is_none());
    }
}
