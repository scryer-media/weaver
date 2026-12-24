// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A stream closed by the end that has everything, while the ACKs of the last
// data and both sends of its FIN are lost.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Notify,
    time::Instant,
    try_join,
};

use super::{link_transport, sockets};
use crate::{SocketOpts, raw::Type, test_util::setup_test_logging};

#[derive(Default)]
struct Wire {
    // When the client sent its one data packet.
    data: Vec<Duration>,
    // What the server sent once connected, when, and whether it was lost.
    server: Vec<(Type, Duration, bool)>,
    client_resets: usize,
}

// The client's one packet arrives at once, but nothing the server sends gets
// through until the client sends that packet a fourth time. The server closes
// when the third arrives, with the whole stream read, so its FIN goes twice
// before the fourth: that one must still find the server there.
#[tokio::test(start_paused = true)]
async fn a_delivered_stream_whose_fin_is_lost_twice_ends_without_an_error() {
    setup_test_logging();
    let addr = |port| SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let (server, client) = sockets(addr(1), addr(2), 0, Duration::ZERO, SocketOpts::default());
    let (accepted, connected) = try_join!(server.accept(), client.connect(addr(1))).unwrap();

    let start = Instant::now();
    let wire = Arc::new(Mutex::new(Wire::default()));
    let third = Arc::new(Notify::new());
    let (seen, arrived) = (wire.clone(), third.clone());
    *link_transport(&client).path.lock() = Some(Box::new(move |header| {
        let mut wire = seen.lock();
        match header.get_type() {
            Type::Data => {
                wire.data.push(start.elapsed());
                if wire.data.len() == 3 {
                    arrived.notify_one();
                }
            }
            Type::Reset => wire.client_resets += 1,
            Type::Fin | Type::State | Type::Syn => {}
        }
        false
    }));
    let seen = wire.clone();
    *link_transport(&server).path.lock() = Some(Box::new(move |header| {
        let mut wire = seen.lock();
        let lost = wire.data.len() < 4;
        wire.server.push((header.get_type(), start.elapsed(), lost));
        lost
    }));

    let serve = async {
        let (mut reader, mut writer) = accepted.split();
        let mut got = [0; 100];
        reader.read_exact(&mut got).await?;
        assert_eq!(got, [7; 100]);
        third.notified().await;
        drop(reader);
        writer.shutdown().await
    };
    let send = async {
        let (reader, mut writer) = connected.split();
        writer.write_all(&[7; 100]).await?;
        writer.flush().await?;
        drop(reader);
        writer.shutdown().await
    };
    try_join!(serve, send).unwrap();

    let wire = wire.lock();
    assert_eq!(wire.data.len(), 4, "{:?}", wire.data);
    let fins: Vec<_> = wire
        .server
        .iter()
        .filter(|(kind, _, _)| *kind == Type::Fin)
        .collect();
    assert_eq!(fins.len(), 2, "{:?}", wire.server);
    assert!(fins.iter().all(|(_, _, lost)| *lost), "{:?}", wire.server);
    // More than the second a peer gets once our FIN is acknowledged.
    assert!(wire.data[3] - fins[0].1 > Duration::from_secs(1));
    assert!(
        wire.server.iter().all(|(kind, _, _)| *kind != Type::Reset),
        "{:?}",
        wire.server
    );
    assert_eq!(wire.client_resets, 0);
}
