// SPDX-License-Identifier: GPL-3.0-or-later
//! Measure the IP header at the receiving end, before forwarding each
//! datagram. The translated ICE addresses never reach the kernel.
use super::*;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, BufReader};

#[cfg(target_os = "linux")]
mod benchmark;

struct Observed {
    socket: Arc<dyn DatagramSocket>,
    local: SocketAddr,
    peer: SocketAddr,
    relay: SocketAddr,
}

impl DatagramSocket for Observed {
    fn bind_addr(&self) -> SocketAddr {
        self.local
    }

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(async move {
            let (len, from) = self.socket.recv_from(buf).await?;
            assert_eq!(from, self.relay);
            Ok((len, self.peer))
        })
    }

    fn send_to<'a>(&'a self, buf: &'a [u8], to: SocketAddr) -> BoxFuture<'a, io::Result<usize>> {
        assert_eq!(to, self.peer);
        self.socket.send_to(buf, self.relay)
    }

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        to: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        assert_eq!(to, self.peer);
        self.socket.poll_send_to(cx, buf, self.relay)
    }

    fn send_many_most(&self) -> usize {
        self.socket.send_many_most()
    }

    fn poll_send_many(
        &self,
        cx: &mut Context<'_>,
        bytes: &[u8],
        parts: &[(usize, SocketAddr)],
    ) -> Poll<io::Result<usize>> {
        let translated: Vec<_> = parts
            .iter()
            .map(|&(len, to)| {
                assert_eq!(to, self.peer);
                (len, self.relay)
            })
            .collect();
        self.socket.poll_send_many(cx, bytes, &translated)
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires python3 with IP_RECVTOS and kernel loopback"]
async fn kernel_reports_one_default_class_for_ice_handshake_and_data() {
    let left = crate::test_support::loopback_udp().await;
    let right = crate::test_support::loopback_udp().await;
    let mut observer = tokio::process::Command::new("python3")
        .args(["-I", "-c", include_str!("traffic.py")])
        .arg(left.bind_addr().port().to_string())
        .arg(right.bind_addr().port().to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(observer.stdout.take().unwrap()).lines();
    let port: u16 = lines.next_line().await.unwrap().unwrap().parse().unwrap();
    let link = |socket, local, peer| {
        Arc::new(Observed {
            socket,
            local,
            peer,
            relay: (Ipv4Addr::LOCALHOST, port).into(),
        })
    };
    let dirs = [TempDir::new().unwrap(), TempDir::new().unwrap()];
    let a = endpoint(&dirs[0], link(left, CLIENT, PEER), None, 1).await;
    let b = endpoint(&dirs[1], link(right, PEER, CLIENT), None, 2).await;
    let transfer = Transfer::new("traffic", &a, &b).await;
    // Keep stdin open independently of Child::wait, which closes it on poll.
    let keep_alive = observer.stdin.take().unwrap();
    tokio::select! {
        status = observer.wait() => panic!("observer exited early {status:?}"),
        () = async {
            exchange(&a, &b, transfer.seed.info_hash(), false, None).await.unwrap();
            transfer.verify().await;
        } => {}
    }
    a.stop().await;
    b.stop().await;
    drop(keep_alive);
    assert!(observer.wait().await.unwrap().success());
    println!("{}", lines.next_line().await.unwrap().unwrap());
}
