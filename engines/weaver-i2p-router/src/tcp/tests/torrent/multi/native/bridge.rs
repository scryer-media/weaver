// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! End the measured copy at a byte boundary. The controller separately
//! confirms both endpoints' final receipts before releasing the client.
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, Take};

struct Payload<T>(Take<T>);

impl<T: AsyncRead + Unpin> AsyncRead for Payload<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let remaining = buf.remaining();
        ready!(Pin::new(&mut self.0).poll_read(cx, buf))?;
        if self.0.limit() != 0 && remaining > 0 && remaining == buf.remaining() {
            return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
        }
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Payload<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.0.get_mut()).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.get_mut()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Only the payload is complete. The receipts use the same stream.
        self.poll_flush(cx)
    }
}

pub(super) async fn payload(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    bytes: u64,
) -> io::Result<()> {
    let copied = tokio::io::copy_bidirectional_with_sizes(
        &mut Payload((&mut *client).take(bytes)),
        &mut Payload((&mut *stream).take(bytes)),
        32768,
        32768,
    )
    .await?;
    assert_eq!(copied, (bytes, bytes));
    Ok(())
}

pub(super) async fn finish(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> io::Result<()> {
    assert_eq!(client.read_u8().await?, b'+');
    complete(client, stream).await
}

pub(super) async fn complete(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> io::Result<()> {
    stream.write_all(b"+").await?;
    stream.flush().await?;
    assert_eq!(stream.read_u8().await?, b'!');
    client.write_all(b"!").await?;
    client.flush().await?;
    assert_eq!(client.read_u8().await?, b'=');
    stream.write_all(b"=").await?;
    stream.flush().await?;
    // Local EOF means the controller saw every peer validate '='.
    // A lost remote FIN must not hold a completed comparison open.
    assert_eq!(client.read(&mut [0]).await?, 0);
    client.shutdown().await
}

#[tokio::test]
async fn verified_receipts_finish_while_the_peer_remains_open() {
    let (mut app, mut client) = tokio::io::duplex(32);
    let (mut peer, mut stream) = tokio::io::duplex(32);
    app.write_all(b"first+=").await.unwrap();
    app.shutdown().await.unwrap();
    peer.write_all(b"other!").await.unwrap();
    assert!(matches!(
        futures::poll!(Box::pin(async {
            payload(&mut client, &mut stream, 2).await?;
            payload(&mut client, &mut stream, 3).await?;
            finish(&mut client, &mut stream).await
        })),
        Poll::Ready(Ok(()))
    ));
    let mut received = [0; 7];
    peer.read_exact(&mut received).await.unwrap();
    assert_eq!(&received, b"first+=");
    app.read_exact(&mut received[..6]).await.unwrap();
    assert_eq!(&received[..6], b"other!");
}
