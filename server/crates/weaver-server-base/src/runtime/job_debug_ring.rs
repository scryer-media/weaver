// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The last few debug lines of each job, kept whatever the log level is.
//
// A stall is usually reported at INFO, where the lines that explain it —
// the job's own DEBUG and TRACE events — were filtered out long before the
// report fired. The binary installs a tracing layer that feeds every such
// event carrying a `job_id` field into a small ring per job, and the code that
// reports a stall calls [`dump`] to write that ring out beside the report, as
// one "stall diagnostics" record per episode.
//
// A job's ring is replayed once per stall episode. A report names the job's
// progress, its downloaded wire bytes, and the ring remembers the progress of
// its last replay: a report at that same progress is the same episode and
// writes nothing, however many reports fire or whichever of them fires. Once
// the job has moved, the next report replays again. Progress itself never
// touches the rings, so the download path pays nothing for the episodes.
//
// Capture sits on the download and decode hot paths, so it is kept cheap:
// rings are sharded by job so threads working different jobs do not share a
// lock, and a line is stamped with the raw wall-clock time, which is only
// rendered as text when a dump writes it out.
//
// Rings are bounded per job and in the number of jobs held, and dropped when
// the job's runtime is purged, so a process that never stalls pays only the
// capture itself.
//
// A replay never repeats the captured event's own record. The episode's one
// record carries every captured line as text in its `replayed` field, so a
// reader scanning the log for an event's message can tell the event itself
// from a later replay of it.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::SystemTime;

use jiff::Timestamp;
use tracing::{Level, warn};

use crate::date_text::{Fraction, UtcMark, rfc3339_zoned};
use crate::local_zone::to_local;

// Lines kept per job. Older lines fall off the front.
pub const LINES_PER_JOB: usize = 256;

// Jobs holding a ring at once. A purge normally removes a job's ring; this
// only bounds what a job that is never purged can leave behind.
const MAX_JOBS: usize = 512;

// Lock shards. Each job lives in one shard, so threads working different jobs
// rarely meet on the same lock.
const SHARDS: usize = 64;

// What one captured event said, kept in parts rather than as a rendered line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedEvent {
    pub level: Level,
    pub target: &'static str,
    pub message: String,
    // The event's other fields as ` name=value` pairs, `job_id` included.
    pub fields: String,
}

// One captured event and when it was recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DebugLine {
    pub at: SystemTime,
    pub event: CapturedEvent,
}

impl DebugLine {
    // The capture time as local RFC 3339 with microseconds.
    pub fn timestamp(&self) -> String {
        let at = Timestamp::try_from(self.at).unwrap_or(Timestamp::UNIX_EPOCH);
        rfc3339_zoned(&to_local(at), Fraction::Micros, UtcMark::Z)
    }
}

// One job's recent lines, and the job's progress when a report last replayed
// them.
struct JobRing {
    lines: VecDeque<DebugLine>,
    replayed_at: Option<u64>,
}

type Shard = HashMap<u64, JobRing>;

// Per-job rings of debug lines.
pub struct JobDebugRings {
    lines_per_job: usize,
    jobs_per_shard: usize,
    shards: Box<[Mutex<Shard>]>,
}

impl JobDebugRings {
    pub fn new(lines_per_job: usize, max_jobs: usize) -> Self {
        let max_jobs = max_jobs.max(1);
        // Never more shards than jobs, so the per-shard bound multiplied back
        // out never exceeds `max_jobs` by more than rounding.
        let shard_count = max_jobs.min(SHARDS);
        Self {
            lines_per_job: lines_per_job.max(1),
            jobs_per_shard: max_jobs.div_ceil(shard_count),
            shards: (0..shard_count)
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
        }
    }

    // Appends one event to the job's ring, stamped with the current time.
    pub fn record(&self, job_id: u64, event: CapturedEvent) {
        let line = DebugLine {
            at: SystemTime::now(),
            event,
        };
        let mut shard = self.shard(job_id);
        if !shard.contains_key(&job_id) && shard.len() >= self.jobs_per_shard {
            // Nothing tells the rings which job is oldest, and a job that is
            // still running keeps refilling its own. Starting this shard over
            // costs the diagnostics of a stall nobody has reported yet,
            // nothing more.
            shard.clear();
        }
        let ring = shard.entry(job_id).or_insert_with(|| JobRing {
            lines: VecDeque::with_capacity(self.lines_per_job.min(16)),
            replayed_at: None,
        });
        if ring.lines.len() >= self.lines_per_job {
            ring.lines.pop_front();
        }
        ring.lines.push_back(line);
    }

    // Removes and returns the job's ring, oldest line first.
    pub fn take(&self, job_id: u64) -> Vec<DebugLine> {
        self.shard(job_id)
            .remove(&job_id)
            .map_or_default(|ring| Vec::from(ring.lines))
    }

    // The lines a stall report made at the job's `progress` should write
    // out, oldest first: the job's whole ring on the first report at that
    // progress, nothing on every later one. Lines handed out leave the ring;
    // lines captured after keep collecting for the next episode.
    pub fn replay(&self, job_id: u64, progress: u64) -> Vec<DebugLine> {
        let mut shard = self.shard(job_id);
        let Some(ring) = shard.get_mut(&job_id) else {
            return Vec::new();
        };
        if ring.replayed_at == Some(progress) || ring.lines.is_empty() {
            return Vec::new();
        }
        ring.replayed_at = Some(progress);
        Vec::from(std::mem::take(&mut ring.lines))
    }

    pub fn forget(&self, job_id: u64) {
        self.shard(job_id).remove(&job_id);
    }

    fn shard(&self, job_id: u64) -> MutexGuard<'_, Shard> {
        // Job ids are handed out in sequence, so the low bits already spread
        // concurrent jobs across shards.
        let index = (job_id % self.shards.len() as u64) as usize;
        self.shards[index]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(test)]
    fn job_count(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.lock().unwrap().len())
            .sum()
    }
}

static RINGS: OnceLock<JobDebugRings> = OnceLock::new();

// Turns capture on for this process. Until it is called, [`record`] and
// [`dump`] do nothing, so a process without the layer holds no rings.
pub fn install() {
    let _ = RINGS.get_or_init(|| JobDebugRings::new(LINES_PER_JOB, MAX_JOBS));
}

// Appends one captured event to the job's ring, stamped with the current time.
pub fn record(job_id: u64, event: CapturedEvent) {
    if let Some(rings) = RINGS.get() {
        rings.record(job_id, event);
    }
}

// Removes and returns the job's ring, oldest line first, without writing it.
pub fn take(job_id: u64) -> Vec<DebugLine> {
    RINGS.get().map_or_default(|rings| rings.take(job_id))
}

// Drops the job's ring without writing it.
pub fn forget(job_id: u64) {
    if let Some(rings) = RINGS.get() {
        rings.forget(job_id);
    }
}

// The stall report a job's ring is written out beside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StallReason {
    NotEligible,
    NoLane,
    BodyFetchFailed,
    RouteFull,
    LanesSaturated,
    NoServer,
}

impl StallReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotEligible => "dispatch stall: job not eligible",
            Self::NoLane => "owned blocking download lane could not be acquired",
            Self::BodyFetchFailed => "NNTP BODY fetch failed",
            Self::RouteFull => "downloads waiting: the news server's network route is full",
            Self::LanesSaturated => "downloads waiting: local BODY lane capacity is saturated",
            Self::NoServer => "downloads waiting: no eligible news server",
        }
    }
}

// Writes the job's ring out at WARN, once per stall episode, and clears it,
// as one record: the count, the first and last capture times, and every
// captured line in `replayed`, oldest first. A replayed
// line is a DEBUG or TRACE event, so it is written inside the episode's one
// record rather than as a WARN record of its own: an episode is one warning,
// however many lines explain it.
//
// Callers are the throttled stall reports, each naming the job's `progress`.
// Only the first report at a given progress writes; the rest, and any report
// over an empty ring, write nothing.
pub fn dump(job_id: u64, progress: u64, reason: StallReason) {
    let Some(rings) = RINGS.get() else {
        return;
    };
    let lines = rings.replay(job_id, progress);
    let (Some(first), Some(last)) = (lines.first(), lines.last()) else {
        return;
    };
    warn!(
        job_id,
        reason = reason.as_str(),
        lines = lines.len(),
        first_at = %first.timestamp(),
        last_at = %last.timestamp(),
        replayed = render(&lines).as_str(),
        "stall diagnostics: the job's recent debug lines"
    );
}

// The replayed lines as one line of text, oldest first, each `at=.. level=..
// target=.. message=".."` and its fields, joined by ` | ` so a text log keeps
// the record on one line. A replay never takes the captured event's own
// `LEVEL target: message` shape, so a search for an event's message finds
// the event itself apart from a replay.
//
// A record longer than the log delivery limit is dropped on every sink, so
// the text keeps within [`MAX_REPLAYED_BYTES`]: it keeps the newest lines that
// fit and opens with how many earlier lines it cut.
fn render(lines: &[DebugLine]) -> String {
    render_within(lines, MAX_REPLAYED_BYTES)
}

// Bytes the replayed text may take once written out. Half the delivery limit
// leaves the other half for the record's own fields and timestamps.
const MAX_REPLAYED_BYTES: usize = super::log_delivery::MAX_EVENT_BYTES / 2;

// Room kept for the note naming the cut lines.
const CUT_NOTE_BYTES: usize = 48;

const SEPARATOR: &str = " | ";

// Ends a line trimmed to fit.
const TRIMMED_MARK: &str = " [trimmed]";

fn render_within(lines: &[DebugLine], budget: usize) -> String {
    let budget = budget.saturating_sub(CUT_NOTE_BYTES);
    let mut kept = Vec::new();
    let mut used = 0usize;
    for line in lines.iter().rev() {
        let piece = render_line(line);
        let cost = written_len(&piece) + SEPARATOR.len();
        if used + cost > budget {
            break;
        }
        used += cost;
        kept.push(piece);
    }
    // The newest line alone is longer than the budget: it is kept trimmed,
    // at a character boundary, rather than leaving the note alone.
    if kept.is_empty()
        && let Some(newest) = lines.last()
    {
        let piece = render_line(newest);
        let room = budget.saturating_sub(SEPARATOR.len() + TRIMMED_MARK.len());
        let mut end = 0;
        let mut written = 0;
        for (at, c) in piece.char_indices() {
            written += written_len(c.encode_utf8(&mut [0; 4]));
            if written > room {
                break;
            }
            end = at + c.len_utf8();
        }
        let mut trimmed = piece[..end].to_owned();
        trimmed.push_str(TRIMMED_MARK);
        used = written_len(&trimmed) + SEPARATOR.len();
        kept.push(trimmed);
    }
    let cut = lines.len() - kept.len();
    let mut text = String::with_capacity(used + CUT_NOTE_BYTES);
    if cut > 0 {
        text.push_str(&format!("{cut} earlier lines cut"));
    }
    for piece in kept.iter().rev() {
        if !text.is_empty() {
            text.push_str(SEPARATOR);
        }
        text.push_str(piece);
    }
    text
}

fn render_line(line: &DebugLine) -> String {
    let mut text = String::new();
    text.push_str("at=");
    text.push_str(&line.timestamp());
    text.push_str(" level=");
    text.push_str(line.event.level.as_str());
    text.push_str(" target=");
    text.push_str(line.event.target);
    text.push_str(&format!(" message={:?}", line.event.message));
    text.push_str(&line.event.fields);
    text
}

// The length of `text` once a sink writes it as a quoted debug string. Each
// character costs what `escape_debug` writes for it: two bytes for a quote
// or backslash, and `\u{..}` for a control, format or other unprintable
// character (six bytes for DEL, eight for U+200E). Costed a character at a
// time, which is never less than the string's own escaping.
fn written_len(text: &str) -> usize {
    text.chars()
        .map(|c| {
            let escaped = c.escape_debug();
            // One character out means it is written as itself.
            if c == '\'' || escaped.len() == 1 {
                c.len_utf8()
            } else {
                escaped.len()
            }
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(message: &str) -> CapturedEvent {
        CapturedEvent {
            level: Level::DEBUG,
            target: "weaver_test",
            message: message.to_string(),
            fields: String::new(),
        }
    }

    fn texts(lines: Vec<DebugLine>) -> Vec<String> {
        lines.into_iter().map(|line| line.event.message).collect()
    }

    #[test]
    fn a_ring_keeps_only_its_newest_lines() {
        let rings = JobDebugRings::new(3, 8);
        for index in 0..5 {
            rings.record(7, event(&format!("line {index}")));
        }

        assert_eq!(texts(rings.take(7)), vec!["line 2", "line 3", "line 4"]);
        assert!(rings.take(7).is_empty(), "taking a ring clears it");
    }

    #[test]
    fn rings_are_kept_per_job_and_forgotten_per_job() {
        let rings = JobDebugRings::new(4, 8);
        rings.record(1, event("one"));
        rings.record(2, event("two"));

        rings.forget(1);

        assert!(rings.take(1).is_empty());
        assert_eq!(texts(rings.take(2)), vec!["two"]);
    }

    #[test]
    fn the_number_of_jobs_held_is_bounded() {
        let rings = JobDebugRings::new(4, 2);
        rings.record(1, event("one"));
        rings.record(2, event("two"));
        rings.record(3, event("three"));

        assert!(rings.job_count() <= 2);
        assert_eq!(texts(rings.take(3)), vec!["three"]);
    }

    #[test]
    fn the_job_bound_holds_across_every_shard() {
        let rings = JobDebugRings::new(2, MAX_JOBS);
        for job_id in 0..(MAX_JOBS as u64 * 3) {
            rings.record(job_id, event("line"));
        }

        assert!(rings.job_count() <= MAX_JOBS, "{}", rings.job_count());
        assert_eq!(
            texts(rings.take(MAX_JOBS as u64 * 3 - 1)),
            vec!["line"],
            "the newest job keeps its ring"
        );
    }

    #[test]
    fn a_ring_replays_once_per_stall_episode() {
        let rings = JobDebugRings::new(8, 8);
        rings.record(5, event("before the stall"));
        assert_eq!(texts(rings.replay(5, 100)), vec!["before the stall"]);

        rings.record(5, event("still stalled"));
        assert!(
            rings.replay(5, 100).is_empty(),
            "a second report of the same episode writes nothing"
        );

        rings.record(5, event("stalled again"));
        assert_eq!(
            texts(rings.replay(5, 164)),
            vec!["still stalled", "stalled again"],
            "progress ends the episode, and the next report replays what built up"
        );
    }

    #[test]
    fn a_report_over_an_empty_ring_leaves_the_episode_unreported() {
        let rings = JobDebugRings::new(8, 8);
        assert!(rings.replay(6, 0).is_empty());
        rings.record(6, event("first line"));
        assert_eq!(rings.replay(6, 0).len(), 1);
        assert!(rings.replay(6, 0).is_empty());
        assert!(rings.replay(6, 10).is_empty(), "nothing new was captured");
        rings.record(6, event("next line"));
        assert_eq!(texts(rings.replay(6, 10)), vec!["next line"]);
    }

    #[test]
    fn an_episode_renders_every_line_in_one_text_oldest_first() {
        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60);
        let lines = vec![
            DebugLine {
                at,
                event: CapturedEvent {
                    fields: " job_id=5 rows=3".to_string(),
                    ..event("checkpoint written")
                },
            },
            DebugLine {
                at,
                event: event("lane parked"),
            },
        ];

        let text = render(&lines);
        let stamp = lines[0].timestamp();
        assert_eq!(
            text,
            format!(
                "at={stamp} level=DEBUG target=weaver_test message=\"checkpoint written\" \
                 job_id=5 rows=3 | at={stamp} level=DEBUG target=weaver_test \
                 message=\"lane parked\""
            )
        );
    }

    #[test]
    fn a_long_episode_keeps_its_newest_lines_within_the_delivery_limit() {
        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60);
        // Field episodes ran to about 150 lines of about 236 bytes; 400 such
        // lines with quoted fields is well past the delivery limit.
        let lines: Vec<DebugLine> = (0..400)
            .map(|index| DebugLine {
                at,
                event: CapturedEvent {
                    fields: format!(
                        " job_id=5 lane=3 server=\"news.example\" reason=\"waiting on a connection\" index={index}"
                    ),
                    ..event(&format!("line {index} of a long stall episode"))
                },
            })
            .collect();
        assert!(
            lines
                .iter()
                .map(|line| render_line(line).len())
                .sum::<usize>()
                > super::super::log_delivery::MAX_EVENT_BYTES
        );

        let text = render(&lines);

        assert!(written_len(&text) <= MAX_REPLAYED_BYTES, "{}", text.len());
        assert!(text.ends_with("index=399"), "the newest line is kept last");
        let kept = text.split(SEPARATOR).count() - 1;
        assert!(kept > 0);
        assert!(
            text.starts_with(&format!("{} earlier lines cut | ", 400 - kept)),
            "{}",
            &text[..80]
        );
        let first_kept = 400 - kept;
        assert!(text.contains(&format!("message=\"line {first_kept} of")));
        assert!(!text.contains(&format!("message=\"line {} of", first_kept - 1)));
    }

    // A newest line longer than the budget is kept trimmed at a character
    // boundary, and only the lines before it count as cut.
    #[test]
    fn a_newest_line_longer_than_the_budget_is_trimmed_to_fit() {
        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60);
        let line = |message: &str, fields: String| DebugLine {
            at,
            event: CapturedEvent {
                fields,
                ..event(message)
            },
        };
        // Multi-byte characters and quotes, so neither a byte cut nor the
        // escaping can push the text over.
        let huge = format!(" detail=\"{}\"", "é\"".repeat(MAX_REPLAYED_BYTES));
        let lines = vec![
            line("older one", String::new()),
            line("older two", String::new()),
            line("the newest", huge),
        ];

        let text = render(&lines);

        assert!(written_len(&text) <= MAX_REPLAYED_BYTES, "{}", text.len());
        assert!(
            text.starts_with("2 earlier lines cut | at="),
            "{}",
            &text[..60]
        );
        assert!(text.contains("message=\"the newest\""));
        assert!(text.ends_with(TRIMMED_MARK));
        assert!(!text.contains("older"));

        // Alone, it is trimmed with no cut note.
        let text = render(&lines[2..]);
        assert!(text.starts_with("at="), "{}", &text[..60]);
        assert!(text.ends_with(TRIMMED_MARK));
        assert!(written_len(&text) <= MAX_REPLAYED_BYTES);
    }

    // A character the sink writes as an escape is costed at the escape's
    // length, so an episode full of them still fits once written.
    #[test]
    fn unprintable_characters_are_costed_as_they_are_written() {
        assert_eq!(written_len("\u{7f}"), 6);
        assert_eq!(written_len("\u{200e}"), 8);
        assert_eq!(written_len("\u{1}"), 5);
        assert_eq!(written_len("\n\"\\"), 6);
        assert_eq!(written_len("it's é"), 7);
        for sample in ["\u{7f}", "\u{200e}", "a\u{200e}b\u{7f}\u{1}\t\"é\u{feff}"] {
            let quoted = format!("{sample:?}");
            assert!(
                written_len(sample) >= quoted.len() - 2,
                "{quoted} is written longer than it was costed"
            );
        }

        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60);
        let lines: Vec<DebugLine> = (0..200)
            .map(|index| DebugLine {
                at,
                event: CapturedEvent {
                    fields: format!(" name=\"{}\" index={index}", "\u{200e}\u{7f}".repeat(20)),
                    ..event("a line of marks and deletes")
                },
            })
            .collect();

        let text = render(&lines);

        // What a sink writes for the text, less its two quotes.
        let as_written = format!("{text:?}").len() - 2;
        assert!(as_written <= MAX_REPLAYED_BYTES, "{as_written}");
        assert!(text.ends_with("index=199"));
        assert!(text.contains("earlier lines cut | "));
    }

    #[test]
    fn a_short_episode_renders_whole_without_a_cut_note() {
        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60);
        let lines: Vec<DebugLine> = (0..3)
            .map(|index| DebugLine {
                at,
                event: event(&format!("line {index}")),
            })
            .collect();

        let text = render(&lines);

        let whole: Vec<String> = lines.iter().map(render_line).collect();
        assert_eq!(text, whole.join(SEPARATOR));
        assert!(!text.contains("earlier lines cut"));
    }

    #[test]
    fn a_line_renders_its_capture_time_only_on_request() {
        let line = DebugLine {
            at: SystemTime::UNIX_EPOCH + std::time::Duration::from_micros(1_500_000),
            event: event("stamped"),
        };

        let rendered = line.timestamp();
        let parsed = crate::date_text::parse_rfc3339(&rendered).expect(&rendered);
        assert_eq!(parsed.as_microsecond(), 1_500_000, "{rendered}");
    }
}
