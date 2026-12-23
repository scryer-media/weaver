// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A peer that has nothing and asks for whole pieces, read as sent: it checks
// none, so it shows what the torrent sent.

use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub(super) struct Reader(TcpStream);

impl Reader {
    // Connected to the torrent `hash` at `addr` and let to ask. One turned
    // away comes again: the torrent takes one connection from an address,
    // and may have yet to let the last one go.
    pub(super) async fn of(addr: SocketAddr, hash: [u8; 20]) -> Self {
        loop {
            if let Some(reader) = Self::taken(addr, hash).await {
                return reader;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn taken(addr: SocketAddr, hash: [u8; 20]) -> Option<Self> {
        let mut stream = TcpStream::connect(addr).await.ok()?;
        // It speaks the Fast Extension: a block it is refused is said to be.
        let mut hello = b"\x13BitTorrent protocol\0\0\0\0\0\0\0\x04".to_vec();
        hello.extend_from_slice(&hash);
        hello.extend_from_slice(b"-XX0001-readingpeer0");
        // After the handshake, that it is interested.
        hello.extend_from_slice(&[0, 0, 0, 1, 2]);
        stream.write_all(&hello).await.ok()?;
        let mut theirs = [0u8; 68];
        stream.read_exact(&mut theirs).await.ok()?;
        let mut reader = Self(stream);
        while reader.message().await?.first() != Some(&1) {}
        Some(reader)
    }

    // The piece as it was sent, or None when the torrent refused it or hung
    // up instead.
    pub(super) async fn piece(&mut self, piece: u32, len: usize) -> Option<Vec<u8>> {
        let mut ask = vec![0, 0, 0, 13, 6];
        for part in [piece, 0, len as u32] {
            ask.extend_from_slice(&part.to_be_bytes());
        }
        self.0.write_all(&ask).await.ok()?;
        loop {
            let message = self.message().await?;
            match message.first() {
                Some(&7) => return Some(message[9..].to_vec()),
                Some(&16) => return None,
                _ => {}
            }
        }
    }

    async fn message(&mut self) -> Option<Vec<u8>> {
        let size = self.0.read_u32().await.ok()?;
        let mut message = vec![0u8; size as usize];
        self.0.read_exact(&mut message).await.ok()?;
        Some(message)
    }
}
