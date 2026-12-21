// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! i2pd's stream sender, modelled line by line from libi2pd/Streaming.cpp
//! (i2pd bc35425), serving 16 KiB blocks to Weaver's receiver as a seed
//! answers requests. Weaver's ACKs reach it over a path its ACK turn picks.
//! Every step waits on the next due time of the model, the network or
//! Weaver; nothing sleeps.

use std::collections::BTreeMap;

use super::*;

// Streaming.h:55-81, Destination.h:98, Destination.cpp:1045-1051.
const MTU: usize = 1812;
const MAX_NUM_RESEND_ATTEMPTS: i32 = 10;
const INITIAL_WINDOW_SIZE: f32 = 10.0;
const MIN_WINDOW_SIZE: f32 = 3.0;
const MAX_WINDOW_SIZE: f32 = 512.0;
const MAX_WINDOW_SIZE_INC_PER_RTT: f64 = 512.0;
const RTT_EWMA_ALPHA: f64 = 0.1;
const SLOWRTT_EWMA_ALPHA: f64 = 0.03;
const PREV_SPEED_KEEP_TIME_COEFF: f64 = 0.2;
const MIN_RTO: i32 = 20;
const INITIAL_RTT: f64 = 1500.0;
const INITIAL_RTO: i32 = 9000;
const INITIAL_PACING_TIME: u64 = 1000 * 1500 / 10;
const MIN_SEND_ACK_TIMEOUT: u64 = 2;
// The random part, `GetRandom () % SEND_INTERVAL_VARIANCE` (:1712), is
// left out; every pacing time here is far above it and replaces it.
const SEND_INTERVAL: u64 = 5000;
const DEFAULT_INITIAL_ACK_DELAY: u64 = 200;

// A BitTorrent block, and the request for it.
const BLOCK: usize = 16 << 10;
const REQUEST: [u8; 17] = [0; 17];
// i2pd's data and its own ACKs reach Weaver over one path; Weaver's paced
// data (the requests) over its lane's path. Both stay up.
const FORWARD: Duration = Duration::from_millis(400);
const LANE: Duration = Duration::from_millis(400);
const RUN: Duration = Duration::from_secs(300);
// ts in milliseconds since the epoch; 0 means unset in i2pd.
const EPOCH_MS: u64 = 1_700_000_000_000;

/// One of the paths Weaver's unpaced packets take, by `turn % len`.
#[derive(Clone, Copy)]
pub(super) struct Path {
    latency: Duration,
    /// From this long into the run, the path drops what it carries.
    dead_from: Option<Duration>,
    /// For a while, the path takes this long instead.
    spike: Option<(Duration, Duration, Duration)>,
    /// In each period, the path takes this long for its first stretch.
    flap: Option<(Duration, Duration, Duration)>,
}

impl Path {
    const fn up(ms: u64) -> Self {
        Self {
            latency: Duration::from_millis(ms),
            dead_from: None,
            spike: None,
            flap: None,
        }
    }

    const fn spikes(ms: u64, from: u64, until: u64, to: u64) -> Self {
        Self {
            latency: Duration::from_millis(ms),
            dead_from: None,
            spike: Some((
                Duration::from_millis(from),
                Duration::from_millis(until),
                Duration::from_millis(to),
            )),
            flap: None,
        }
    }

    const fn flaps(ms: u64, period: u64, slow: u64, to: u64) -> Self {
        Self {
            latency: Duration::from_millis(ms),
            dead_from: None,
            spike: None,
            flap: Some((
                Duration::from_millis(period),
                Duration::from_millis(slow),
                Duration::from_millis(to),
            )),
        }
    }

    // What the path does with a packet sent `now` into the run.
    fn carry(&self, now: Duration) -> Option<Duration> {
        if self.dead_from.is_some_and(|from| now >= from) {
            None
        } else if let Some((from, until, latency)) = self.spike
            && now >= from
            && now < until
        {
            Some(latency)
        } else if let Some((period, slow, latency)) = self.flap
            && now.as_micros() % period.as_micros() < slow.as_micros()
        {
            Some(latency)
        } else {
            Some(self.latency)
        }
    }

    const fn dies(ms: u64, after: u64) -> Self {
        Self {
            latency: Duration::from_millis(ms),
            dead_from: Some(Duration::from_secs(after)),
            spike: None,
            flap: None,
        }
    }
}

struct Sent {
    seq: u32,
    send_time: u64,
    resent: bool,
    len: usize,
}

/// What a run saw.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct Outcome {
    /// Times Weaver's ACK turn advanced (with the turn held, the moves it
    /// would have made).
    pub turn_moves: u32,
    /// ACKs that left packets in flight with the buffer empty, which arm
    /// the tail RTO (:928-932).
    pub tail_armed: u32,
    /// Resends on the send timer once the buffer is empty
    /// (`m_IsResendNeeded`), and those of a packet Weaver already had.
    pub tail_resends: u32,
    pub spurious_tail: u32,
    /// Resends on the resend timer, and those of a packet Weaver had.
    pub timeout_resends: u32,
    pub spurious_timeout: u32,
    /// RTT samples whose delay terms stopped window growth (:888), apart
    /// from the empty buffer.
    pub growth_stops: u32,
    /// Delay-based window drops (:896-900).
    pub window_drops: u32,
    /// Timeout resends past the first: window 10, RTO 9 s (:1915-1935).
    pub second_timeouts: u32,
    pub reached_limit: bool,
    /// Weaver's packets lost on a dead path.
    pub lost_acks: u32,
    pub bytes: u64,
    pub secs: u64,
}

impl Outcome {
    pub fn rate(&self) -> u64 {
        self.bytes / self.secs.max(1)
    }
}

/// i2pd's `Stream`, the sending half and what the receiving half does
/// with Weaver's requests and ACKs. Times in microseconds of the run;
/// `ts` in milliseconds as `GetMillisecondsSinceEpoch`.
struct Sender {
    now: u64,
    rtt: f64,
    min_rtt: f64,
    slow_rtt: f64,
    fast_rtt: f64,
    window_size: f32,
    max_window_size: f32,
    last_window_drop_size: f32,
    window_drop_target_size: f32,
    window_inc_counter: i32,
    rto: i32,
    ack_delay: u64,
    prev_rtt_sample: i32,
    jitter: f64,
    pacing_time: u64,
    pacing_time_rem: u64,
    last_send_time: u64,
    session_last_send_time: u64,
    last_ack_receive_time: u64,
    ack_receive_interval: u64,
    last_window_inc_time: u64,
    last_ack_request_time: u64,
    num_resend_attempts: i32,
    num_packets_to_send: i32,
    jitter_accum: u64,
    jitter_div: i32,
    drop_window_delay_seq: u32,
    sequence_number: u32,
    last_received: i32,
    is_ack_send_scheduled: bool,
    is_nacked: bool,
    is_first_ack: bool,
    is_resend_needed: bool,
    is_first_rtt_sample: bool,
    is_send_time: bool,
    is_win_dropped: bool,
    is_time_out_resend: bool,
    is_buffer_empty: bool,
    sent: Vec<Sent>,
    nacked: Vec<u32>,
    send_buffer: usize,
    send_timer: Option<u64>,
    resend_timer: Option<u64>,
    ack_timer: Option<u64>,
    ended: bool,
    /// Packets for Weaver, drained by the run.
    out: Vec<Packet>,
    /// Packets Weaver has received, by sequence.
    arrived: Vec<bool>,
    seen: Outcome,
}

impl Sender {
    // The constructor for an incoming stream (Streaming.cpp:145-160).
    fn new() -> Self {
        Self {
            now: 0,
            rtt: INITIAL_RTT,
            min_rtt: INITIAL_RTT,
            slow_rtt: INITIAL_RTT,
            fast_rtt: INITIAL_RTT,
            window_size: INITIAL_WINDOW_SIZE,
            max_window_size: MAX_WINDOW_SIZE,
            last_window_drop_size: 0.0,
            window_drop_target_size: 0.0,
            window_inc_counter: 0,
            rto: INITIAL_RTO,
            ack_delay: DEFAULT_INITIAL_ACK_DELAY,
            prev_rtt_sample: INITIAL_RTT as i32,
            jitter: 0.0,
            pacing_time: INITIAL_PACING_TIME,
            pacing_time_rem: 0,
            last_send_time: 0,
            session_last_send_time: 0,
            last_ack_receive_time: 0,
            ack_receive_interval: DEFAULT_INITIAL_ACK_DELAY,
            last_window_inc_time: 0,
            last_ack_request_time: 0,
            num_resend_attempts: 0,
            num_packets_to_send: 0,
            jitter_accum: 0,
            jitter_div: 1,
            drop_window_delay_seq: INITIAL_WINDOW_SIZE as u32,
            sequence_number: 0,
            last_received: -1,
            is_ack_send_scheduled: false,
            is_nacked: false,
            is_first_ack: false,
            is_resend_needed: false,
            is_first_rtt_sample: false,
            is_send_time: true,
            is_win_dropped: true,
            is_time_out_resend: false,
            is_buffer_empty: false,
            sent: Vec::new(),
            nacked: Vec::new(),
            send_buffer: 0,
            send_timer: None,
            resend_timer: None,
            ack_timer: None,
            ended: false,
            out: Vec::new(),
            arrived: Vec::new(),
            seen: Outcome::default(),
        }
    }

    fn ts(&self) -> u64 {
        EPOCH_MS + self.now / 1000
    }

    // Weaver's SYN, sequence 0, in order: ProcessPacket (:460), then the
    // SYN back (:322-324), which SendBuffer sends while the status is new
    // (:1083, :1116-1123) and which asks for no ACK.
    fn syn(&mut self) {
        self.last_received = 0;
        self.schedule_send();
        let ts = self.ts();
        self.sequence_number = 1;
        self.sent.push(Sent {
            seq: 0,
            send_time: ts,
            resent: false,
            len: 0,
        });
        self.is_buffer_empty = true;
        self.last_send_time = ts;
        self.session_last_send_time = ts;
        self.is_send_time = false;
        self.schedule_resend();
    }

    // HandleNextPacket (:219-404) for what Weaver sends here.
    fn receive(&mut self, packet: &Packet) {
        if let Some(through) = packet.ack {
            let nacks: Vec<u32> = packet.nacks.iter().collect();
            self.process_ack(through, &nacks);
        }
        let seqn = packet.seq as i32;
        if seqn == 0 && self.last_received >= 0 {
            // A plain ACK; with a delay of 0, ProcessOptions answers it
            // (:240-244, :728-745).
            if packet.delay == Some(0) {
                self.immediate_ack();
            }
            return;
        }
        if seqn == self.last_received + 1 {
            // :288-317, ProcessPacket :460. The request is answered after
            // the posted quick ACK (:733-744), as the seed writes the block.
            self.last_received = seqn;
            if !self.is_ack_send_scheduled {
                self.schedule_ack(self.ack_timeout());
            }
            if packet.delay == Some(0) {
                self.immediate_ack();
            }
            if !packet.payload.is_empty() {
                self.send_buffer += BLOCK;
                self.send_buffer();
            }
        } else if seqn <= self.last_received {
            // A duplicate (:326-345).
            if !self.is_ack_send_scheduled {
                self.quick_ack();
                self.schedule_ack(self.ack_timeout());
            }
        } else {
            panic!("Weaver's requests reach the seed in order");
        }
    }

    fn ack_timeout(&self) -> u64 {
        // `auto ackTimeout = m_RTT/10`, capped at m_AckDelay, taken as int.
        (self.rtt / 10.0).min(self.ack_delay as f64) as u64
    }

    fn immediate_ack(&mut self) {
        if self.is_ack_send_scheduled {
            self.quick_ack();
            self.schedule_ack(self.ack_timeout());
        } else {
            self.quick_ack();
        }
    }

    fn quick_ack(&mut self) {
        self.out.push(Packet {
            seq: 0,
            ack: Some(self.last_received as u32),
            ..Packet::default()
        });
    }

    // ScheduleAck (:1957-1966).
    fn schedule_ack(&mut self, timeout: u64) {
        self.is_ack_send_scheduled = true;
        self.ack_timer = Some(self.now + timeout.max(MIN_SEND_ACK_TIMEOUT) * 1000);
    }

    // HandleAckSendTimer (:1969-2010), open stream past its first packet.
    fn ack_timer_fired(&mut self) {
        self.ack_timer = None;
        if self.is_ack_send_scheduled {
            self.quick_ack();
            self.is_ack_send_scheduled = false;
        }
    }

    // ProcessAck (:773-967).
    fn process_ack(&mut self, ack_through: u32, nacks: &[u32]) {
        let mut acknowledged = false;
        let ts = self.ts();
        if ack_through > self.sequence_number {
            return;
        }
        let mut rtt_sample = i32::MAX;
        let mut inc_counter = 0;
        self.is_nacked = false;
        self.is_resend_needed = false;
        self.nacked.clear();
        let mut at = 0;
        while at < self.sent.len() {
            let seqn = self.sent[at].seq;
            if seqn > ack_through {
                break;
            }
            if nacks.contains(&seqn) {
                self.nacked.push(seqn);
                self.is_nacked = true;
                at += 1;
                continue;
            }
            let sent = self.sent.remove(at);
            let rtt = ts as i64 - sent.send_time as i64;
            if seqn == 0 {
                self.is_first_rtt_sample = true;
                rtt_sample = if rtt < 0 { 1 } else { rtt as i32 };
            } else if !sent.resent && rtt >= 0 {
                // m_TunnelsChangeSequenceNumber stays 0 (:1649 is commented out).
                rtt_sample = rtt_sample.min(rtt as i32);
            }
            acknowledged = true;
            if (self.window_inc_counter as f32) < self.max_window_size
                && !self.is_first_ack
                && !self.is_win_dropped
            {
                inc_counter += 1;
            }
        }
        // :834-842
        if self.last_ack_receive_time != 0 {
            let interval = ts - self.last_ack_receive_time;
            self.ack_receive_interval = if self.ack_receive_interval != 0 {
                (self.ack_receive_interval + interval) / 2
            } else {
                interval
            };
        }
        self.last_ack_receive_time = ts;
        if rtt_sample != i32::MAX {
            if self.is_first_rtt_sample && !self.is_first_ack {
                // :849-860
                self.rtt = f64::from(rtt_sample);
                self.min_rtt = self.rtt;
                self.slow_rtt = f64::from(rtt_sample);
                self.fast_rtt = f64::from(rtt_sample);
                self.prev_rtt_sample = rtt_sample;
                self.jitter = f64::from(rtt_sample / 5);
                self.jitter += 5.0;
                self.jitter_accum = self.jitter as u64;
                self.jitter_div = 1;
                self.is_first_rtt_sample = false;
            } else {
                // :862, integer halves.
                self.rtt = f64::from((self.prev_rtt_sample + rtt_sample) / 2);
            }
            if !self.is_win_dropped {
                // :864-886
                self.slow_rtt =
                    SLOWRTT_EWMA_ALPHA * self.rtt + (1.0 - SLOWRTT_EWMA_ALPHA) * self.slow_rtt;
                self.fast_rtt = RTT_EWMA_ALPHA * self.rtt + (1.0 - RTT_EWMA_ALPHA) * self.fast_rtt;
                let mut jitter = 0.0;
                if rtt_sample > self.prev_rtt_sample {
                    jitter = f64::from(rtt_sample - self.prev_rtt_sample);
                } else if rtt_sample < self.prev_rtt_sample {
                    jitter = f64::from(self.prev_rtt_sample - rtt_sample);
                }
                if jitter != 0.0 {
                    jitter += 5.0;
                    self.jitter_accum = (self.jitter_accum as f64 + jitter) as u64;
                    self.jitter = (self.jitter_accum / self.jitter_div as u64) as f64;
                    self.jitter_div += 1;
                }
                if self.min_rtt > self.rtt {
                    self.min_rtt = self.rtt;
                    self.fast_rtt = self.min_rtt + self.jitter;
                    self.slow_rtt = self.min_rtt + self.jitter;
                }
            }
            // :888-893, growth stops at MinRTT + 4 x jitter.
            let four = self.min_rtt + self.jitter * 4.0;
            let delayed = self.fast_rtt >= four
                || self.rtt >= four
                || self.slow_rtt >= four
                || self.rtt > self.fast_rtt;
            if delayed {
                self.seen.growth_stops += 1;
            }
            if self.is_buffer_empty || delayed {
                inc_counter = 0;
                self.window_inc_counter = 0;
            }
            self.window_inc_counter += inc_counter;
            // :896-900, the window drops at MinRTT + 8 x jitter.
            let eight = self.min_rtt + self.jitter * 8.0;
            if self.rtt > self.slow_rtt
                && self.slow_rtt >= self.fast_rtt
                && self.fast_rtt > eight
                && self.slow_rtt > eight
                && !self.is_win_dropped
            {
                self.seen.window_drops += 1;
                self.process_window_drop();
            }
            self.update_pacing_time();
            self.prev_rtt_sample = rtt_sample;
            // :904-908
            let was_initial = self.rto == INITIAL_RTO;
            self.rto = MIN_RTO
                .max((self.rtt + self.jitter * 2.0 + self.ack_receive_interval as f64) as i32);
            if was_initial {
                self.schedule_resend();
            }
        }
        // :914-923
        if self.is_win_dropped && ack_through > self.drop_window_delay_seq {
            self.is_first_rtt_sample = true;
            self.is_win_dropped = false;
        }
        if self.window_drop_target_size != 0.0
            && self.sent.len() as f32 <= self.window_drop_target_size
        {
            self.window_size = self.window_drop_target_size;
            self.window_drop_target_size = 0.0;
        }
        if acknowledged || self.is_nacked {
            self.schedule_resend();
        }
        // :928-932, the tail RTO of 1.5 x RTT.
        if self.send_buffer == 0 && !self.sent.is_empty() {
            self.seen.tail_armed += 1;
            self.is_resend_needed = true;
            self.rto = MIN_RTO
                .max((self.rtt * 1.5 + self.jitter + self.ack_receive_interval as f64) as i32);
        }
        // :933-939
        if self.sent.is_empty() && self.send_buffer == 0 {
            self.resend_timer = None;
            self.send_timer = None;
            self.last_ack_receive_time = 0;
            self.ack_receive_interval = self.ack_delay;
        }
        if acknowledged && self.is_first_ack {
            self.is_first_ack = false;
        }
        // :947-960
        if acknowledged {
            self.num_resend_attempts = 0;
            self.is_time_out_resend = false;
            self.send_buffer();
        }
    }

    // SendBuffer (:1040-1226), for an established stream.
    fn send_buffer(&mut self) {
        self.schedule_send();
        let ts = self.ts();
        // `int numMsgs = m_WindowSize - m_SentPackets.size ()`
        let mut num_msgs = (self.window_size - self.sent.len() as f32) as i32;
        if num_msgs <= 0 || !self.is_send_time {
            self.last_send_time = ts;
            return;
        } else if num_msgs > self.num_packets_to_send {
            num_msgs = self.num_packets_to_send;
        }
        // The shared window (:1063-1078) holds this stream alone, under
        // m_MaxWindowSize.
        let was_empty = self.sent.is_empty();
        let mut sent = 0;
        while self.send_buffer > 0 && num_msgs > 0 {
            let seq = self.sequence_number;
            self.sequence_number += 1;
            // :1177-1190
            let request = self.last_ack_request_time == 0
                || (ts - self.last_ack_request_time) as f64 > self.min_rtt / 10.0;
            if request {
                self.last_ack_request_time = ts;
            }
            let len = self.send_buffer.min(MTU);
            self.send_buffer -= len;
            self.sent.push(Sent {
                seq,
                send_time: ts,
                resent: false,
                len,
            });
            self.out.push(Packet {
                seq,
                ack: Some(self.last_received as u32),
                delay: request.then_some(0),
                payload: vec![0; len].into(),
                ..Packet::default()
            });
            num_msgs -= 1;
            sent += 1;
        }
        self.is_buffer_empty = self.send_buffer == 0;
        if sent > 0 {
            // No saved packets: the ACK rides on the data (:1205-1209).
            self.is_ack_send_scheduled = false;
            self.ack_timer = None;
            self.last_send_time = ts;
            self.session_last_send_time = ts;
            self.is_send_time = false;
            if was_empty {
                self.schedule_resend();
            }
        }
    }

    // ScheduleSend (:1707-1718).
    fn schedule_send(&mut self) {
        let interval = SEND_INTERVAL.max(self.pacing_time);
        self.send_timer = Some(self.now + interval);
    }

    // HandleSendTimer (:1720-1803).
    fn send_timer_fired(&mut self) {
        self.send_timer = None;
        let ts = self.ts();
        if self.last_send_time != 0 && ts * 1000 > self.last_send_time * 1000 + self.pacing_time {
            let last = if self.session_last_send_time != 0 {
                self.session_last_send_time
            } else {
                self.last_send_time
            };
            let elapsed = self.pacing_time_rem + ts * 1000 - last * 1000;
            self.num_packets_to_send = (elapsed / self.pacing_time) as i32;
            self.pacing_time_rem = elapsed % self.pacing_time;
            self.is_send_time = true;
            if self.num_packets_to_send != 0
                && self.window_inc_counter != 0
                && (self.window_size < self.max_window_size || self.window_drop_target_size != 0.0)
                && self.send_buffer != 0
            {
                self.grow(ts);
            }
            self.last_window_inc_time = ts;
            if self.is_nacked || self.is_resend_needed {
                self.resend_packet();
            } else if self.window_size > self.sent.len() as f32 {
                self.send_buffer();
            }
        } else {
            self.schedule_send();
        }
    }

    // :1753-1792
    fn grow(&mut self, ts: u64) {
        let win_size = if self.window_drop_target_size != 0.0 {
            self.window_drop_target_size
        } else {
            self.window_size
        };
        let mut max_win_size = self.max_window_size;
        if self.last_window_inc_time != 0 {
            max_win_size = ((ts - self.last_window_inc_time) as f64
                / (self.rtt / MAX_WINDOW_SIZE_INC_PER_RTT)
                + f64::from(win_size)) as f32;
        }
        let inc = self.num_packets_to_send.min(self.window_inc_counter);
        let last = f64::from(self.last_window_drop_size);
        let step = |size: f32| -> f32 {
            let size = f64::from(size);
            let add = if last != 0.0 && last >= size {
                f64::from(inc) * (1.0 - (1.0 / ((last + PREV_SPEED_KEEP_TIME_COEFF) / size)))
            } else if last != 0.0 && last < size {
                f64::from(inc) * (size - (last - PREV_SPEED_KEEP_TIME_COEFF)) / size
            } else {
                f64::from(inc) * ((size - (1.0 - PREV_SPEED_KEEP_TIME_COEFF)) / size)
            };
            (size + add) as f32
        };
        if self.window_drop_target_size != 0.0 {
            self.window_drop_target_size = step(self.window_drop_target_size);
            if self.window_drop_target_size > self.max_window_size {
                self.window_drop_target_size = self.max_window_size;
            }
            self.window_inc_counter -= inc;
            if self.window_drop_target_size >= max_win_size {
                self.window_drop_target_size = max_win_size;
            }
        } else {
            self.window_size = step(self.window_size);
            if self.window_size > self.max_window_size {
                self.window_size = self.max_window_size;
            }
            self.window_inc_counter -= inc;
            if self.window_size >= max_win_size {
                self.window_size = max_win_size;
            }
        }
        self.update_pacing_time();
    }

    // ScheduleResend (:1805-1816).
    fn schedule_resend(&mut self) {
        if self.rto <= 0 {
            self.rto = INITIAL_RTO;
        }
        self.resend_timer = Some(self.now + self.rto as u64 * 1000);
    }

    // HandleResendTimer (:1818-1831).
    fn resend_timer_fired(&mut self) {
        self.resend_timer = None;
        self.is_send_time = true;
        if self.rto > INITIAL_RTO {
            self.rto = INITIAL_RTO;
        }
        self.send_timer = None;
        self.is_time_out_resend = true;
        self.is_nacked = false;
        self.is_resend_needed = false;
        self.num_packets_to_send = 1;
        self.resend_packet();
    }

    // ResendPacket (:1833-1955). The SYN-ACK check (:1836-1843) needs
    // m_SequenceNumber == 1, which passes before the first block.
    fn resend_packet(&mut self) {
        if self.num_resend_attempts >= MAX_NUM_RESEND_ATTEMPTS {
            // The status goes to reset and Close sends nothing (:1440-1443).
            self.ended = true;
            self.seen.reached_limit = true;
            return;
        }
        let ts = self.ts();
        let rto = self.rto as u64;
        let mut chosen = Vec::new();
        let take = |sent: &mut Sent, chosen: &mut Vec<u32>| {
            if ts >= sent.send_time + rto {
                sent.resent = ts < sent.send_time + rto * 3;
                sent.send_time = ts;
                chosen.push(sent.seq);
            }
        };
        if self.is_nacked {
            for &seq in &self.nacked {
                if let Some(sent) = self.sent.iter_mut().find(|sent| sent.seq == seq) {
                    take(sent, &mut chosen);
                }
                if chosen.len() as i32 >= self.num_packets_to_send {
                    break;
                }
            }
        } else {
            for sent in &mut self.sent {
                take(sent, &mut chosen);
                if chosen.len() as i32 >= self.num_packets_to_send {
                    break;
                }
            }
        }
        if !chosen.is_empty() && self.is_send_time {
            if self.is_nacked {
                self.num_resend_attempts = 1;
            } else if self.is_time_out_resend {
                self.num_resend_attempts += 1;
            }
            // Loss-based control is off (LOSS_BASED_CONTROL_ENABLED = 0,
            // Streaming.h:84), so the first attempt changes nothing.
            if self.is_time_out_resend && self.num_resend_attempts > 1 {
                self.seen.second_timeouts += 1;
                self.rto = INITIAL_RTO;
                self.window_drop_target_size = INITIAL_WINDOW_SIZE;
                self.last_window_drop_size = 0.0;
                self.window_inc_counter = 0;
                self.is_win_dropped = true;
                self.is_first_rtt_sample = true;
                self.drop_window_delay_seq = 0;
                self.is_first_ack = true;
                self.last_ack_receive_time = 0;
                self.ack_receive_interval = self.ack_delay;
                self.update_pacing_time();
                // It also moves its own outbound tunnel or the lease it
                // sends to; the path to Weaver here has one latency.
            }
            if self.is_time_out_resend {
                self.schedule_resend();
            }
            for seq in chosen {
                let spurious = self.arrived.get(seq as usize).copied().unwrap_or(false);
                if self.is_time_out_resend {
                    self.seen.timeout_resends += 1;
                    self.seen.spurious_timeout += u32::from(spurious);
                } else {
                    self.seen.tail_resends += 1;
                    self.seen.spurious_tail += u32::from(spurious);
                }
                let len = self.sent.iter().find(|sent| sent.seq == seq).unwrap().len;
                self.out.push(Packet {
                    seq,
                    ack: Some(self.last_received as u32),
                    payload: vec![0; len].into(),
                    ..Packet::default()
                });
            }
            self.last_send_time = ts;
            self.session_last_send_time = ts;
            self.is_send_time = false;
        } else {
            self.send_buffer();
        }
        self.is_send_time = false;
        if self.is_time_out_resend {
            self.schedule_resend();
        } else if self.is_nacked || self.is_resend_needed {
            self.schedule_send();
        }
    }

    // UpdatePacingTime (:2140-2151).
    fn update_pacing_time(&mut self) {
        let rtt = if self.is_win_dropped {
            self.slow_rtt
        } else {
            self.min_rtt
        };
        let size = if self.window_drop_target_size != 0.0 {
            self.window_drop_target_size
        } else {
            self.window_size
        };
        self.pacing_time = (rtt * 1000.0 / f64::from(size)).round() as u64;
    }

    // ProcessWindowDrop (:2153-2172).
    fn process_window_drop(&mut self) {
        let six = self.min_rtt + self.jitter * 6.0;
        if self.window_drop_target_size != 0.0 {
            self.last_window_drop_size =
                (f64::from(self.window_drop_target_size) * (six / self.slow_rtt)) as f32;
            self.window_drop_target_size =
                (f64::from(self.last_window_drop_size) * self.min_rtt / self.slow_rtt) as f32;
        } else {
            self.last_window_drop_size =
                (f64::from(self.window_size) * (six / self.slow_rtt)) as f32;
            self.window_drop_target_size =
                (f64::from(self.window_size) * self.min_rtt / self.slow_rtt) as f32;
        }
        if self.window_drop_target_size < MIN_WINDOW_SIZE {
            self.window_drop_target_size = MIN_WINDOW_SIZE;
        }
        self.window_inc_counter = 0;
        self.drop_window_delay_seq = self.sequence_number + self.window_drop_target_size as u32;
        self.is_first_ack = true;
        self.is_win_dropped = true;
        self.update_pacing_time();
    }

    fn next_timer(&self) -> Option<u64> {
        [self.send_timer, self.resend_timer, self.ack_timer]
            .into_iter()
            .flatten()
            .min()
    }

    // Fires every timer due by `now`, earliest first.
    fn fire(&mut self) {
        while let Some(at) = self.next_timer().filter(|&at| at <= self.now) {
            if self.ended {
                return;
            }
            if self.ack_timer == Some(at) {
                self.ack_timer_fired();
            } else if self.resend_timer == Some(at) {
                self.resend_timer_fired();
            } else {
                self.send_timer_fired();
            }
        }
    }
}

enum Leg {
    ToWeaver(Packet),
    ToSender(Packet),
}

/// How Weaver's ACK turn is treated in a run.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Turn {
    /// As the code moves it.
    Moves,
    /// Held at 0 by the test after each packet.
    Held,
}

/// [`Pair::connect`], with Weaver's SYN answered `rtt` after it left, so
/// Weaver opens on the round trip the model's paths give.
async fn connect(pair: &mut Pair, rtt: Duration) -> (Stream, Stream) {
    pair.b.listen(8080).unwrap();
    let (id, left) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 3211, 8080)
        .unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    let (_, right) = pair.b.accept().unwrap();
    pair.sim.advance(rtt);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.is_established(id).unwrap());
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(!forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(!forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    pair.b.close_listener();
    (left.stream, right.stream)
}

/// Serves blocks from the model to Weaver for [`RUN`] and reports.
/// The reader asks for the next block `gap` after it has the last.
pub(super) async fn serve(table: &[Path], gap: Duration, turn: Turn) -> Outcome {
    let mut pair = Pair::new();
    let (mut left, _right) = connect(&mut pair, FORWARD + table[0].latency).await;
    let id = *pair.a.flows.keys().next().unwrap();
    let (us, them) = (pair.a.local.hash(), pair.b.local.hash());
    let (send_id, receive_id, from, to) = {
        let flow = pair.b.flows.values().next().unwrap();
        (flow.remote, flow.id, flow.from, flow.to)
    };
    let origin = pair.env.now();
    let end = RUN.as_micros() as u64;
    let mut model = Sender::new();
    let mut legs: BTreeMap<(u64, u64), Leg> = BTreeMap::new();
    let mut order = 0u64;
    let mut send = |legs: &mut BTreeMap<(u64, u64), Leg>, at: u64, leg: Leg| {
        order += 1;
        legs.insert((at, order), leg);
    };
    // The SYN exchange: Weaver's ACK of i2pd's SYN comes back over the
    // first path.
    model.syn();
    send(
        &mut legs,
        (FORWARD + table[0].latency).as_micros() as u64,
        Leg::ToSender(Packet {
            ack: Some(0),
            ..Packet::default()
        }),
    );
    let mut buf = vec![0; 64 << 10];
    let mut read = 0u64;
    let mut requested = 0u64;
    let mut request_at = Some(0u64);
    let mut outcome = Outcome::default();
    loop {
        let now = pair.env.now().duration_since(origin).as_micros() as u64;
        model.now = now;
        while let Some(entry) = legs.first_entry() {
            if entry.key().0 > now {
                break;
            }
            match entry.remove() {
                Leg::ToWeaver(packet) => {
                    if packet.seq > 0 {
                        let seq = packet.seq as usize;
                        if model.arrived.len() <= seq {
                            model.arrived.resize(seq + 1, false);
                        }
                        model.arrived[seq] = true;
                    }
                    let data = pair
                        .b
                        .local
                        .encode(
                            &Packet {
                                send_id,
                                receive_id,
                                ..packet
                            },
                            us,
                            from,
                            to,
                            (model.rto / 1000) as u8,
                        )
                        .unwrap();
                    let before = pair.a.flows[&id].ack_turn;
                    pair.a.input(&mut pair.env, them, data).await.unwrap();
                    let flow = pair.a.flows.get_mut(&id).unwrap();
                    if flow.ack_turn != before {
                        outcome.turn_moves += 1;
                        if turn == Turn::Held {
                            flow.ack_turn = 0;
                        }
                    }
                    while let Poll::Ready(Ok(n)) = once(left.read(&mut buf)) {
                        if n == 0 {
                            break;
                        }
                        read += n as u64;
                    }
                    if request_at.is_none() && read >= requested * BLOCK as u64 {
                        request_at = Some(now + gap.as_micros() as u64);
                    }
                }
                Leg::ToSender(packet) => model.receive(&packet),
            }
        }
        model.fire();
        if request_at.is_some_and(|at| at <= now) {
            request_at = None;
            requested += 1;
            assert!(matches!(
                once(left.write_all(&REQUEST)),
                Poll::Ready(Ok(()))
            ));
        }
        pair.a.ready.push(id);
        while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
            let packet = Decoded::standalone(&out.data, us, them, 1)
                .unwrap()
                .received
                .packet;
            // Paced data keeps its lane's path; the rest follows the turn.
            let latency = if packet.seq > 0 && !packet.payload.is_empty() {
                LANE
            } else {
                let path = table[usize::from(out.turn) % table.len()];
                match path.carry(Duration::from_micros(now)) {
                    Some(latency) => latency,
                    None => {
                        outcome.lost_acks += 1;
                        continue;
                    }
                }
            };
            send(
                &mut legs,
                now + latency.as_micros() as u64,
                Leg::ToSender(packet),
            );
        }
        for packet in model.out.drain(..) {
            send(
                &mut legs,
                now + FORWARD.as_micros() as u64,
                Leg::ToWeaver(packet),
            );
        }
        if model.ended || now >= end {
            break;
        }
        let weaver = pair
            .a
            .next_deadline()
            .map(|at| at.duration_since(origin).as_micros() as u64);
        let next = [
            legs.first_key_value().map(|(&(at, _), _)| at),
            model.next_timer(),
            weaver,
            request_at,
            Some(end),
        ]
        .into_iter()
        .flatten()
        .min()
        .unwrap()
        .max(now + 1);
        pair.sim.advance(Duration::from_micros(next - now));
    }
    let seen = model.seen;
    Outcome {
        turn_moves: outcome.turn_moves,
        lost_acks: outcome.lost_acks,
        bytes: read,
        secs: pair.env.now().duration_since(origin).as_secs(),
        ..seen
    }
}

// Paths of different latency, both up: the ACK turn only changes which
// latency i2pd measures.
const TWO_LATENCIES: [Path; 2] = [Path::up(400), Path::up(900)];
const SLOW_FIRST: [Path; 2] = [Path::up(900), Path::up(400)];
// The first path dies a minute in: only a move reaches i2pd again.
const FIRST_DIES: [Path; 2] = [Path::dies(400, 60), Path::up(900)];
// The first path takes 2 s for five seconds, a minute in.
const FIRST_SPIKES: [Path; 2] = [Path::spikes(400, 60_000, 65_000, 2000), Path::up(900)];
// The first path takes 3 s for two minutes, a minute in.
const LONG_SPIKE: [Path; 2] = [Path::spikes(400, 60_000, 180_000, 3000), Path::up(900)];
// The first path takes 3 s for two seconds; the second always takes 2.5 s.
const SPIKE_TO_SLOW: [Path; 2] = [Path::spikes(400, 60_000, 62_000, 3000), Path::up(2500)];
// The first path takes 3 s for 2 s of every 7.3 s, so a slow stretch starts
// at every point of a block over the run.
const FIRST_FLAPS: [Path; 2] = [Path::flaps(400, 7300, 2000, 3000), Path::up(900)];
const FLAPS_TO_SLOW: [Path; 2] = [Path::flaps(400, 7300, 2000, 3000), Path::up(2500)];
const BOTH_FLAP: [Path; 2] = [
    Path::flaps(400, 7300, 2000, 3000),
    Path::flaps(900, 5100, 2000, 3000),
];

// What decides the rule: a move of the ACK turn must never make i2pd drop
// its window, reach its resend limit or serve less where holding the turn
// would not.
fn moving_does_no_harm(name: &str, moves: Outcome, held: Outcome) {
    eprintln!("{name} moves: {moves:?} rate {} B/s", moves.rate());
    eprintln!("{name} held:  {held:?} rate {} B/s", held.rate());
    assert!(!moves.reached_limit || held.reached_limit, "{name}");
    assert!(moves.window_drops <= held.window_drops, "{name}");
    assert!(moves.bytes >= held.bytes, "{name}");
}

#[tokio::test]
async fn i2pd_serving_blocks_over_acks_on_two_latencies() {
    for (name, table) in [
        ("400/900", &TWO_LATENCIES[..]),
        ("900/400", &SLOW_FIRST[..]),
        ("400 dies/900", &FIRST_DIES[..]),
        ("400 spikes/900", &FIRST_SPIKES[..]),
        ("400 long spike/900", &LONG_SPIKE[..]),
        ("400 spikes/2500", &SPIKE_TO_SLOW[..]),
        ("400 flaps/900", &FIRST_FLAPS[..]),
        ("400 flaps/2500", &FLAPS_TO_SLOW[..]),
        ("400 flaps/900 flaps", &BOTH_FLAP[..]),
    ] {
        for gap in [
            Duration::from_millis(500),
            Duration::from_secs(3),
            Duration::from_secs(10),
        ] {
            let moves = serve(table, gap, Turn::Moves).await;
            let held = serve(table, gap, Turn::Held).await;
            moving_does_no_harm(&format!("{name} gap {gap:?}"), moves, held);
        }
    }
    // Only a move reaches i2pd again once the first path dies; held, its
    // timer resends until a request's ACK comes over the lane.
    let moves = serve(&FIRST_DIES, Duration::from_secs(3), Turn::Moves).await;
    let held = serve(&FIRST_DIES, Duration::from_secs(3), Turn::Held).await;
    assert_eq!((moves.turn_moves, moves.lost_acks), (1, 2));
    assert!(held.lost_acks > moves.lost_acks && held.bytes < moves.bytes);
}

// A 3 s stretch on the first path, starting at each point of a block in
// 88 ms steps a minute in, while the reader waits 3 s between blocks: the
// block's last ACK crosses i2pd's timer.
#[tokio::test]
async fn i2pd_serving_blocks_over_a_slow_stretch_at_each_point_of_a_block() {
    for second in [900, 2500] {
        let mut sums = [Outcome::default(); 2];
        for (sum, turn) in sums.iter_mut().zip([Turn::Moves, Turn::Held]) {
            for step in 0..50 {
                let from = 60_000 + step * 88;
                let table = [Path::spikes(400, from, from + 3000, 3000), Path::up(second)];
                let seen = serve(&table, Duration::from_secs(3), turn).await;
                sum.turn_moves += seen.turn_moves;
                sum.tail_armed += seen.tail_armed;
                sum.tail_resends += seen.tail_resends;
                sum.spurious_tail += seen.spurious_tail;
                sum.timeout_resends += seen.timeout_resends;
                sum.spurious_timeout += seen.spurious_timeout;
                sum.growth_stops += seen.growth_stops;
                sum.window_drops += seen.window_drops;
                sum.second_timeouts += seen.second_timeouts;
                sum.reached_limit |= seen.reached_limit;
                sum.lost_acks += seen.lost_acks;
                sum.bytes += seen.bytes;
                sum.secs += seen.secs;
            }
        }
        moving_does_no_harm(&format!("400 stretch/{second}"), sums[0], sums[1]);
    }
}
