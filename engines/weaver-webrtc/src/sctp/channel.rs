// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! RFC 8831 / 8832. A single bidirectional ordered stream carries binary
//! data. Stream parity follows DTLS, irrespective of who sent the SDP offer.

use super::{Reason, wire::*};

pub(super) const OPEN: &[u8] = &[3, 0, 1, 0, 0, 0, 0, 0, 0, 4, 0, 0, b'd', b'a', b't', b'a'];
pub(super) const ACK: &[u8] = &[2];
const DCEP: u32 = 50;
const BINARY: u32 = 53;
const BINARY_PARTIAL: u32 = 52;
pub(super) const EMPTY_BINARY: u32 = 57;

pub(super) enum Action {
    Wait,
    Opened,
    Accept,
    Deliver,
    Reset(u16),
}

#[derive(Default)]
struct Control {
    header: [u8; 12],
    length: usize,
    // A label or protocol may be longer than the receive window. Check
    // UTF-8 incrementally, retaining only an incomplete code point.
    pending: [u8; 4],
    used: usize,
}

impl Control {
    fn push(&mut self, mut bytes: &[u8]) -> Result<(), Reason> {
        if self.length < 12 {
            let n = (12 - self.length).min(bytes.len());
            self.header[self.length..self.length + n].copy_from_slice(&bytes[..n]);
            self.length += n;
            bytes = &bytes[n..];
        }
        if bytes.is_empty() {
            return Ok(());
        }
        let split = 12 + usize::from(u16_at(&self.header, 8));
        let end = split + usize::from(u16_at(&self.header, 10));
        if bytes.len() > end - self.length {
            return Err(Reason::Channel);
        }
        for &b in bytes {
            self.pending[self.used] = b;
            self.used += 1;
            match str::from_utf8(&self.pending[..self.used]) {
                Ok(_) => self.used = 0,
                Err(e) if e.error_len().is_some() || self.used == 4 => return Err(Reason::Channel),
                Err(_) => {}
            }
            self.length += 1;
            if self.length == split && self.used != 0 {
                return Err(Reason::Channel);
            }
        }
        Ok(())
    }

    fn open(&self) -> bool {
        self.header[0] == 3
            && self.used == 0
            && self.length
                == 12 + usize::from(u16_at(&self.header, 8)) + usize::from(u16_at(&self.header, 10))
    }
}

pub(super) struct Channel {
    offerer: bool,
    local_parity: u16,
    pub sid: Option<u16>,
    pub open: bool,
    ssn: u16,
    partial: Option<(u16, u32)>,
    control: Control,
}

impl Channel {
    pub fn new(offerer: bool, dtls_client: bool) -> Self {
        let local_parity = u16::from(!dtls_client);
        Self {
            offerer,
            local_parity,
            sid: offerer.then_some(local_parity),
            open: false,
            ssn: 0,
            partial: None,
            control: Control::default(),
        }
    }

    pub fn fragmented(&self) -> bool {
        self.partial.is_some()
    }

    pub fn receive(&mut self, data: Data<'_>) -> Result<Action, Reason> {
        if self.sid.is_some_and(|sid| sid != data.sid)
            || (self.sid.is_none() && data.sid % 2 == self.local_parity)
        {
            return Ok(Action::Reset(data.sid));
        }
        if data.flags & UNORDERED != 0 || data.ssn != self.ssn {
            return Err(Reason::Channel);
        }
        let message = (data.sid, data.ppid);
        let begin = data.flags & BEGIN != 0;
        let end = data.flags & END != 0;
        if (begin && self.partial.is_some()) || (!begin && self.partial != Some(message)) {
            return Err(Reason::Channel);
        }
        self.partial = (!end).then_some(message);
        if end {
            self.ssn = self.ssn.wrapping_add(1);
        }
        match data.ppid {
            DCEP => {
                self.control.push(data.bytes)?;
                if !end {
                    return Ok(Action::Wait);
                }
                let control = std::mem::take(&mut self.control);
                if self.open {
                    // RFC 8832 §6 closes a channel on a second OPEN. Never
                    // treat it as another handshake or acknowledge it.
                    return if control.open() {
                        Ok(Action::Reset(data.sid))
                    } else {
                        Err(Reason::Channel)
                    };
                }
                if self.offerer {
                    // Pion sends three zero padding bytes inside its ACK.
                    // Continue emitting the single octet specified by DCEP.
                    if !matches!(
                        &control.header[..control.length.min(12)],
                        [2] | [2, 0, 0, 0]
                    ) {
                        return Err(Reason::Channel);
                    }
                    self.open = true;
                    return Ok(Action::Opened);
                }
                if !control.open() || control.header[1] != 0 {
                    self.ssn = 0;
                    return Ok(Action::Reset(data.sid));
                }
                self.sid = Some(data.sid);
                self.open = true;
                Ok(Action::Accept)
            }
            // Firefox can send its first ordered binary messages on our
            // stream before its DCEP ACK. Charge the normal receive window.
            // Association::read keeps them hidden until a valid ACK.
            BINARY | BINARY_PARTIAL if self.open || self.offerer => Ok(Action::Deliver),
            EMPTY_BINARY
                if (self.open || self.offerer) && begin && end && data.bytes.len() == 1 =>
            {
                Ok(Action::Wait)
            }
            51 | 54 | 56 => Err(Reason::Text),
            _ => Err(Reason::Channel),
        }
    }
}
