// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use frame::{Block, Blocks};
use ntcp2::Secrets;

struct Pending {
    body: Vec<u8>,
    offset: usize,
    _charge: Charge,
}

#[derive(Default)]
struct Read {
    prefix: [u8; 2],
    offset: usize,
    length: Option<usize>,
    body: Option<(Vec<u8>, Charge)>,
}

impl Read {
    async fn fill(
        &mut self,
        io: &Shared,
        stream: &mut tokio::io::ReadHalf<Stream>,
        env: &impl Env,
        rx: &mut frame::Receiver,
    ) -> Result<()> {
        while self.offset < 2 {
            self.offset += io
                .input
                .read(env, stream, &mut self.prefix[self.offset..])
                .await?;
        }
        let len = match self.length {
            Some(len) => len,
            None => {
                let len = rx.length(self.prefix)?;
                self.length = Some(len);
                len
            }
        };
        if self.body.is_none() {
            let charge = io.budget.wait(Class::Links, len).await?;
            self.body = Some((vec![0; len], charge));
        }
        let (body, _) = self.body.as_mut().ok_or(Error::Closed)?;
        while self.offset < len + 2 {
            self.offset += io
                .input
                .read(env, stream, &mut body[self.offset - 2..])
                .await?;
        }
        Ok(())
    }
}

/// One outstanding frame per direction. A cancelled read or flush resumes
/// at its exact byte offset, including either byte of the masked length.
pub struct Link {
    live: Option<crate::driver::metrics::Live>,
    io: Arc<Shared>,
    stream: Option<(tokio::io::ReadHalf<Stream>, tokio::io::WriteHalf<Stream>)>,
    peer: RouterHash,
    tx: frame::Sender,
    rx: frame::Receiver,
    read: Read,
    write: Option<Pending>,
    _slot: OwnedSemaphorePermit,
    pub(super) inbound: Option<OwnedSemaphorePermit>,
    pub(crate) confirmed_record: Option<(crate::directory::Verified, Charge)>,
    _state: Charge,
}

impl Link {
    pub(super) fn open(
        io: Arc<Shared>,
        stream: Stream,
        peer: RouterHash,
        keys: Secrets,
        slot: OwnedSemaphorePermit,
    ) -> Result<Self> {
        io.route.check()?;
        let state = io.budget.charge(Class::Links, 4096)?;
        Ok(Self {
            live: Some(io.metrics.tcp.open()),
            io,
            stream: Some(tokio::io::split(stream)),
            peer,
            tx: frame::Sender::new(&keys.send_key, &keys.send_sip)?,
            rx: frame::Receiver::new(&keys.recv_key, &keys.recv_sip)?,
            read: Read::default(),
            write: None,
            _slot: slot,
            inbound: None,
            confirmed_record: None,
            _state: state,
        })
    }

    pub fn peer(&self) -> RouterHash {
        self.peer
    }
    pub fn generation(&self) -> Generation {
        self.io.route.generation
    }
    pub fn received(&self) -> u64 {
        self.rx.received()
    }

    /// Queuing never waits or borrows the caller's blocks after returning.
    /// On Busy flush the existing frame before trying again.
    pub fn queue(&mut self, blocks: &[Block<'_>]) -> Result<()> {
        self.queue_reserved(blocks, None, None)
    }

    pub(crate) fn queue_reserved(
        &mut self,
        blocks: &[Block<'_>],
        reserved: Option<Charge>,
        transit: Option<(Instant, crate::relay::Priority)>,
    ) -> Result<()> {
        self.io.route.check()?;
        if self.stream.is_none() {
            return Err(Error::Closed);
        }
        if self.write.is_some() {
            return Err(Error::Busy);
        }
        let len = frame::wire_len(blocks)? + 2;
        if transit.is_some_and(|(now, priority)| !self.io.transit.admit(now, len, priority)) {
            // Only drop before sealing, while the nonce is unchanged.
            self.io.metrics.discard(len);
            for block in blocks {
                if let Block::I2np(bytes) = block {
                    self.io.metrics.transit.discarded(bytes.len());
                }
            }
            return Ok(());
        }
        let charge = match reserved {
            Some(charge) => charge,
            None => self.io.budget.charge(Class::Links, len)?,
        };
        let mut body = Vec::with_capacity(len);
        self.tx.seal_prefixed(blocks, &mut body)?;
        // The frame length prefix and authentication tag enclose the
        // encoded blocks, including any explicit padding.
        self.io.metrics.framed_tcp(2 + 16);
        self.write = Some(Pending {
            body,
            offset: 0,
            _charge: charge,
        });
        Ok(())
    }

    pub async fn flush(&mut self, env: &impl Env) -> Result<()> {
        let (_, stream) = self.stream.as_mut().ok_or(Error::Closed)?;
        let result = self
            .io
            .route
            .guard(Self::send(&self.io, stream, &mut self.write, env))
            .await;
        if result.is_err() {
            self.close()
        }
        result
    }

    async fn send(
        io: &Shared,
        stream: &mut tokio::io::WriteHalf<Stream>,
        pending: &mut Option<Pending>,
        env: &impl Env,
    ) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        if let Some(p) = pending {
            while p.offset < p.body.len() {
                p.offset += io.output.write(env, stream, &p.body[p.offset..]).await?;
            }
            stream.flush().await?;
            *pending = None;
        }
        Ok(())
    }

    pub(crate) fn writing(&self) -> bool {
        self.write.is_some()
    }

    /// Process authenticated blocks in place and return the buffer credit
    /// before waiting for more data. RouterInfo signatures remain unchecked.
    pub async fn receive<T>(
        &mut self,
        env: &impl Env,
        handle: impl FnOnce(Blocks<'_>) -> T,
    ) -> Result<T> {
        self.progress(env, false, handle)
            .await?
            .ok_or(Error::Closed)
    }

    /// A write completion returns None. When a read wins, the next poll
    /// resumes the pending write with its original deadline and offset.
    pub(crate) async fn progress<T>(
        &mut self,
        env: &impl Env,
        duplex: bool,
        handle: impl FnOnce(Blocks<'_>) -> T,
    ) -> Result<Option<T>> {
        Ok(self
            .progress_frame(env, duplex)
            .await?
            .map(|(body, _credit)| handle(body.blocks())))
    }

    pub(crate) async fn progress_frame(
        &mut self,
        env: &impl Env,
        duplex: bool,
    ) -> Result<Option<(frame::Opened, Charge)>> {
        let (stream, writer) = self.stream.as_mut().ok_or(Error::Closed)?;
        let result = self
            .io
            .route
            .guard(async {
                tokio::select! {
                    read = self.read.fill(&self.io, stream, env, &mut self.rx) => read?,
                    sent = Self::send(&self.io, writer, &mut self.write, env), if duplex && self.write.is_some() => {
                        sent?;
                        return Ok(None);
                    }
                }
                let (body, charge) =
                    std::mem::take(&mut self.read).body.ok_or(Error::Closed)?;
                let frame = self.rx.open_owned(body)?;
                self.io.route.check()?;
                Ok(Some((frame, charge)))
            })
            .await;
        if result.is_err() {
            self.close()
        }
        result
    }

    fn close(&mut self) {
        self.live = None;
        self.stream = None;
        self.read = Read::default();
        self.write = None;
    }
}
