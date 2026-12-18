// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Shape actual socket bytes, including the handshake, tags and length fields.
//! The driver polls all links on one task. A pending syscall spends no credit.

use super::{Env, Error, Result};
use std::{
    future::poll_fn,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    task::Poll,
    time::{Duration, Instant},
};
use tokio::io::ReadBuf;

pub(crate) struct Meter {
    origin: Instant,
    rate: Option<u64>,
    due: AtomicU64,
    pub bytes: AtomicU64,
}

impl Meter {
    pub fn new(origin: Instant, kib: Option<u32>) -> Result<Self> {
        if kib.is_some_and(|v| !(5..=10_000_000).contains(&v)) {
            return Err(Error::Limits);
        }
        Ok(Self {
            origin,
            rate: kib.map(|v| u64::from(v) * 1024),
            due: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        })
    }

    fn ticks(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.origin)
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64
    }

    pub(crate) fn delay(&self, now: Instant) -> Duration {
        Duration::from_nanos(
            self.due
                .load(Relaxed)
                .saturating_sub(self.ticks(now).saturating_add(250_000_000)),
        )
    }

    /// Number of bytes we can send before the last datagram in a batch.
    /// The last write may run past this balance, as a TCP write may.
    pub(crate) fn credit(&self, now: Instant) -> usize {
        let Some(rate) = self.rate else {
            return usize::MAX;
        };
        let ticks = self.ticks(now);
        let available = ticks
            .saturating_add(250_000_000)
            .saturating_sub(self.due.load(Relaxed).max(ticks));
        (u128::from(available) * u128::from(rate) / 1_000_000_000)
            .try_into()
            .unwrap_or(usize::MAX)
    }

    pub(crate) fn spent(&self, now: Instant, bytes: usize) {
        self.bytes.fetch_add(bytes as u64, Relaxed);
        if let Some(rate) = self.rate {
            let cost = (bytes as u64 * 1_000_000_000).div_ceil(rate);
            let now = self.ticks(now);
            let _ = self
                .due
                .try_update(Relaxed, Relaxed, |t| Some(t.max(now).saturating_add(cost)));
        }
    }

    async fn transfer(
        &self,
        env: &impl Env,
        mut op: impl FnMut(&mut std::task::Context<'_>) -> Poll<std::io::Result<usize>>,
    ) -> Result<usize> {
        loop {
            let step = poll_fn(|cx| {
                let now = env.now();
                let delay = self.delay(now);
                if !delay.is_zero() {
                    return Poll::Ready(Ok(Err(delay)));
                }
                op(cx).map(|r| {
                    r.map(|n| {
                        self.spent(now, n);
                        Ok(n)
                    })
                })
            })
            .await?;
            match step {
                Err(delay) => tokio::time::sleep(delay).await,
                Ok(0) => return Err(Error::Closed),
                Ok(n) => return Ok(n),
            }
        }
    }

    pub async fn read(
        &self,
        env: &impl Env,
        stream: &mut (impl tokio::io::AsyncRead + Unpin),
        buf: &mut [u8],
    ) -> Result<usize> {
        self.transfer(env, |cx| {
            let mut read = ReadBuf::new(buf);
            Pin::new(&mut *stream)
                .poll_read(cx, &mut read)
                .map_ok(|_| read.filled().len())
        })
        .await
    }

    pub async fn write(
        &self,
        env: &impl Env,
        stream: &mut (impl tokio::io::AsyncWrite + Unpin),
        buf: &[u8],
    ) -> Result<usize> {
        self.transfer(env, |cx| Pin::new(&mut *stream).poll_write(cx, buf))
            .await
    }
}

#[test]
fn quarter_second_credit_and_a_single_overshoot() {
    let now = Instant::now();
    let meter = Meter::new(now, Some(8)).unwrap();
    meter.spent(now, 2048);
    assert!(meter.delay(now).is_zero());
    meter.spent(now, 1024);
    assert_eq!(meter.delay(now), Duration::from_millis(125));
    assert!(meter.delay(now + Duration::from_millis(125)).is_zero());
    assert_eq!(meter.bytes.load(Relaxed), 3072);
    assert!(Meter::new(now, Some(0)).is_err());
}
