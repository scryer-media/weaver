// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::os::fd::{AsRawFd, RawFd};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

const HEADER: usize = 13;
const BLOCK: usize = 16 * 1024;

// The socket's receive low-water mark.
fn low_water(fd: RawFd) -> libc::c_int {
    let mut value: libc::c_int = 0;
    let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()).unwrap();
    // SAFETY: `fd` is a socket the test holds open; the option is a c_int.
    let got = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVLOWAT,
            std::ptr::from_mut(&mut value).cast(),
            &mut len,
        )
    };
    assert_eq!(got, 0, "{}", io::Error::last_os_error());
    value
}

// Our end of a loopback connection, its descriptor, and the peer's end.
async fn pair() -> (tokio::net::TcpStream, RawFd, tokio::net::TcpStream) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (ours, theirs) = tokio::join!(
        weaver_tunnel::test_support::loopback::connect(addr),
        listener.accept()
    );
    let ours = ours.unwrap();
    let fd = ours.as_raw_fd();
    (ours, fd, theirs.unwrap().0)
}

// A Piece message for a whole block, as the peer frames it.
fn piece() -> Vec<u8> {
    let mut frame = u32::try_from(HEADER - 4 + BLOCK)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    frame.push(7);
    frame.extend([0; 8]);
    frame.extend((0..BLOCK).map(|i| (i % 251) as u8));
    frame
}

// The read half of a tunnel stream dialled with a mark, counted as a peer
// link reads it: each mark the reader gives reaches the socket beneath, as
// the reader follows the frame (its length prefix, the rest of the block,
// then the next prefix), and the bytes come through unchanged.
#[tokio::test]
async fn a_tunnel_stream_with_a_mark_hands_the_readers_marks_to_its_socket() {
    let (ours, fd, mut theirs) = pair().await;
    let (stream, mark) = weaver_tunnel::marked(ours);
    assert!(mark.is_some(), "a kernel socket here takes a mark");
    let (read, _write) = halves(DialedStream::Tunnel(stream), mark, &Arc::default());
    let mut read = Counted {
        read,
        outcome: Arc::new(ConnectionOutcome::default()),
        _rides: None,
    };
    let frame = piece();
    theirs.write_all(&frame).await.unwrap();

    read.set_read_mark(4);
    assert_eq!(low_water(fd), 4);
    let mut prefix = [0; 4];
    read.read_exact(&mut prefix).await.unwrap();
    read.set_read_mark(frame.len() - 4);
    assert_eq!(low_water(fd), i32::try_from(frame.len() - 4).unwrap());
    let mut rest = vec![0; frame.len() - 4];
    read.read_exact(&mut rest).await.unwrap();
    read.set_read_mark(4);
    assert_eq!(low_water(fd), 4);
    assert_eq!(prefix[..], frame[..4]);
    assert_eq!(rest[..], frame[4..]);
}

// A tunnel stream dialled with no mark reads as before: the reader's mark
// goes nowhere, the socket keeps its own, and bytes short of the mark are
// read as they come.
#[tokio::test]
async fn a_tunnel_stream_without_a_mark_reads_as_before() {
    let (ours, fd, mut theirs) = pair().await;
    let before = low_water(fd);
    let (read, _write) = halves(DialedStream::Tunnel(Box::new(ours)), None, &Arc::default());
    let mut read = Counted {
        read,
        outcome: Arc::new(ConnectionOutcome::default()),
        _rides: None,
    };
    read.set_read_mark(BLOCK);
    assert_eq!(low_water(fd), before);
    theirs.write_all(b"short of the mark").await.unwrap();
    let mut got = [0; 17];
    read.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"short of the mark");
}
