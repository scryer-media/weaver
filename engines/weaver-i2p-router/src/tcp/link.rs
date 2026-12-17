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
        stream: &mut Stream,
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
    stream: Option<Stream>,
    peer: RouterHash,
    tx: frame::Sender,
    rx: frame::Receiver,
    read: Read,
    write: Option<Pending>,
    _slot: OwnedSemaphorePermit,
    pub(super) inbound: Option<OwnedSemaphorePermit>,
    pub(crate) confirmed_record: Option<Bytes>,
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
            stream: Some(stream),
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
        self.queue_reserved(blocks, None)
    }

    pub(crate) fn queue_reserved(
        &mut self,
        blocks: &[Block<'_>],
        reservation: Option<Charge>,
    ) -> Result<()> {
        self.io.route.check()?;
        if self.stream.is_none() {
            return Err(Error::Closed);
        }
        if self.write.is_some() {
            return Err(Error::Busy);
        }
        let len = frame::wire_len(blocks)? + 2;
        let charge = match reservation {
            Some(held) => held,
            None => self.io.budget.charge(Class::Links, len)?,
        };
        let mut body = Vec::with_capacity(len);
        self.tx.seal_prefixed(blocks, &mut body)?;
        self.write = Some(Pending {
            body,
            offset: 0,
            _charge: charge,
        });
        Ok(())
    }

    pub async fn flush(&mut self, env: &impl Env) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let stream = self.stream.as_mut().ok_or(Error::Closed)?;
        let result = self
            .io
            .route
            .guard(async {
                if let Some(p) = &mut self.write {
                    while p.offset < p.body.len() {
                        let buf = &p.body[p.offset..];
                        p.offset += self.io.output.write(env, stream, buf).await?;
                    }
                    stream.flush().await?;
                    self.write = None;
                }
                Ok(())
            })
            .await;
        if result.is_err() {
            self.close()
        }
        result
    }

    /// Process authenticated blocks in place and return the buffer credit
    /// before waiting for more data. RouterInfo signatures remain unchecked.
    pub async fn receive<T>(
        &mut self,
        env: &impl Env,
        handle: impl FnOnce(Blocks<'_>) -> T,
    ) -> Result<T> {
        let stream = self.stream.as_mut().ok_or(Error::Closed)?;
        let result = self
            .io
            .route
            .guard(async {
                self.read.fill(&self.io, stream, env, &mut self.rx).await?;
                let (mut body, _charge) =
                    std::mem::take(&mut self.read).body.ok_or(Error::Closed)?;
                let blocks = self.rx.open(&mut body)?;
                self.io.route.check()?;
                Ok(handle(blocks))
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
