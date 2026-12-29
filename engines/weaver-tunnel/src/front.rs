// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The accept loop of a proxy front: the SOCKS5 front tunnels are published
// on, and the browser proxy for I2P sites. It owns each connection's task, so
// a front that is stopped ends every connection it carries.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore};

#[async_trait::async_trait]
pub(crate) trait Front: Send + Sync + Sized + 'static {
    // The most connections held at once, those turned away included: past
    // them none is accepted.
    const HELD: usize;

    // A slot for each connection carried at once.
    fn slots(&self) -> &Arc<Semaphore>;
    // Whether `peer` is taken at all. Asked once it has a slot.
    fn permits(&self, _: &SocketAddr) -> bool {
        true
    }
    async fn carry(self: Arc<Self>, stream: TcpStream, peer: SocketAddr);
    // A connection there is no slot for: dropped unless the front answers it.
    async fn turn_away(self: Arc<Self>, _: TcpStream) {}
    // How long to rest after an accept that failed, or None to stop.
    fn accept_failed(&self, error: std::io::Error) -> Option<Duration>;
}

// Runs until `shutdown` is notified or the front stops at a failed accept.
pub(crate) async fn serve<F: Front>(front: Arc<F>, listener: TcpListener, shutdown: Arc<Notify>) {
    // Owning the tasks closes every carried stream when the front is revoked.
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let accepted = tokio::select! {
            biased;
            () = shutdown.notified() => break,
            _ = connections.join_next(), if !connections.is_empty() => continue,
            accepted = listener.accept(), if connections.len() < F::HELD => accepted,
        };
        match accepted {
            Ok((stream, peer)) => {
                let Ok(slot) = front.slots().clone().try_acquire_owned() else {
                    connections.spawn(front.clone().turn_away(stream));
                    continue;
                };
                if !front.permits(&peer) {
                    continue;
                }
                let front = Arc::clone(&front);
                connections.spawn(async move {
                    let _slot = slot;
                    front.carry(stream, peer).await;
                });
            }
            Err(error) => {
                let Some(rest) = front.accept_failed(error) else {
                    break;
                };
                tokio::select! {
                    biased;
                    () = shutdown.notified() => break,
                    () = tokio::time::sleep(rest) => {}
                }
            }
        }
    }
    connections.shutdown().await;
}
