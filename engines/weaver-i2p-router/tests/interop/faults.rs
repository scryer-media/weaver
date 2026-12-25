// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Fault scenarios on the isolated up-load lab. Each cell passes on what the
//! router counted and the bytes that moved, never on elapsed time.
use super::*;
use driver::{Discard, Discards};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Bytes each transfer of a scenario moves.
const MOVE: usize = 1 << 20;

/// Builds a restarted router may finish before its pools must be full.
const BUILD_ALLOWANCE: u64 = 40;

/// A lab router whose counters and stream limits are printed if the batch
/// ends the cell at its budget.
async fn router(fixture: &Arc<store::Fixture>) -> driver::Control {
    let control = driver::Configured::new(
        lab_net().await,
        fixture.clone(),
        fixture.clone(),
        driver::Settings::default(),
    )
    .unwrap()
    .serve_guarded(Watched::new(), fixture.signers(), ())
    .await
    .unwrap();
    report_on_term(control.diagnostics());
    control
}

fn finished(s: &driver::Diagnostics) -> u64 {
    s.builds.success + s.builds.timeout + s.builds.rejected + s.builds.other_errors
}

/// Waits until the live pools hold `paths` tunnels each way, or the router
/// has finished `BUILD_ALLOWANCE` more builds without getting there.
async fn pools(control: &driver::Control, paths: usize, label: &str) {
    let mut state = control.diagnostics();
    let start = finished(&state.borrow());
    let s = state
        .wait_for(|s| {
            (s.builds.inbound >= paths && s.builds.outbound >= paths)
                || finished(s) >= start + BUILD_ALLOWANCE
        })
        .await
        .unwrap()
        .clone();
    eprintln!(
        "RESULT {label} inbound={} outbound={} attempted={} success={} rejected={} expired={} other={} refusals={:?}",
        s.builds.inbound,
        s.builds.outbound,
        s.builds.attempted,
        s.builds.success,
        s.builds.rejected,
        s.builds.timeout,
        s.builds.other_errors,
        s.build_refusals
    );
    assert!(
        s.builds.inbound >= paths && s.builds.outbound >= paths,
        "{label}: pools short of {paths} after {BUILD_ALLOWANCE} builds"
    );
}

async fn open(control: &driver::Control) -> address::AddressHandle {
    let shape = address::Shape {
        quantity: 3,
        length: 3,
        variance: 0,
    };
    let address = control
        .handle()
        .open_address(address::Options {
            inbound: shape,
            outbound: shape,
        })
        .await
        .unwrap();
    pools(control, 5, "address").await;
    address
}

fn discards(control: &driver::Control) -> Discards {
    control.diagnostics().borrow().discards
}

fn changed(label: &str, before: Discards, after: Discards) {
    let moved: Vec<_> = Discard::ALL
        .iter()
        .filter(|&&reason| after.messages(reason) != before.messages(reason))
        .map(|&reason| {
            format!(
                "{reason:?}=+{}/{}B",
                after.messages(reason) - before.messages(reason),
                after.bytes(reason) - before.bytes(reason)
            )
        })
        .collect();
    eprintln!("DISCARDS {label} {}", moved.join(" "));
}

/// Writes `MOVE` bytes to the sink's next accepted stream and waits for its
/// acknowledgement on both the stream and the control channel.
async fn send(address: &address::AddressHandle, sink: &mut Peer, target: DestHash, label: &str) {
    sink.command("SINK").await;
    expect(sink, "ACCEPTING").await;
    let mut stream = match address
        .connect_first(
            target,
            0,
            weaver_i2p_proto::session::Caller::SHARED,
            weaver_i2p_proto::session::FirstBytes::NONE,
        )
        .await
    {
        Ok(opened) => opened.stream,
        Err(error) => panic!("{label}: connect failed: {error:?}"),
    };
    transfer(&mut stream, sink, label).await;
}

/// As `send`, to a destination that came back with new keys and leases:
/// i2pd and Java both keep sending to the lease set they hold until its
/// leases end, so a dial left unanswered before then is dialled again.
async fn send_until_answered(
    address: &address::AddressHandle,
    sink: &mut Peer,
    target: DestHash,
    label: &str,
) {
    sink.command("SINK").await;
    expect(sink, "ACCEPTING").await;
    let started = Instant::now();
    let mut unanswered = 0;
    let mut stream = loop {
        match address
            .connect_first(
                target,
                0,
                weaver_i2p_proto::session::Caller::SHARED,
                weaver_i2p_proto::session::FirstBytes::NONE,
            )
            .await
        {
            Ok(opened) => break opened.stream,
            Err(address::Error::Open(weaver_i2p_proto::session::Unreached::Unanswered)) => {
                unanswered += 1;
            }
            Err(error) => panic!("{label}: connect failed: {error:?}"),
        }
    };
    eprintln!(
        "RESULT {label} answered secs={} unanswered={unanswered}",
        started.elapsed().as_secs()
    );
    transfer(&mut stream, sink, label).await;
}

async fn transfer(
    stream: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin),
    sink: &mut Peer,
    label: &str,
) {
    let mut header = vec![b'W'];
    header.extend_from_slice(&(MOVE as u64).to_be_bytes());
    header.extend_from_slice(&content(0, MOVE));
    stream.write_all(&header).await.unwrap();
    stream.flush().await.unwrap();
    let mut ack = [0];
    stream.read_exact(&mut ack).await.unwrap();
    assert_eq!(&ack, b"+");
    expect(sink, "SUNK W").await;
    eprintln!("RESULT {label} moved bytes={MOVE}");
}

/// A sink whose destination restarts with its own keys on `RESTART`.
async fn fault_sink(router: &str) -> (Peer, Destination) {
    let child = tokio::process::Command::new("python3")
        .current_dir(
            env!("CARGO_MANIFEST_DIR")
                .rsplit_once("/tests/interop")
                .unwrap()
                .0,
        )
        .args(["-B", "tests/interop/lab.py", "fault", router])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut peer = Peer::from_child(child);
    let ready = peer.line().await;
    let remote = Destination::from_base64(ready.strip_prefix("READY ").unwrap()).unwrap();
    Peer::published(&remote.hash()).await;
    (peer, remote)
}

fn far_router() -> &'static str {
    match std::env::var("LAB_CLIENTS").as_deref() {
        Err(_) | Ok("i2pd") => "i2pd",
        Ok("java") => "java",
        Ok(other) => panic!("unknown LAB_CLIENTS {other}"),
    }
}

/// Scenario c: the far end drops every garlic session it held for Weaver.
/// `LAB_CLIENTS` names the far router (i2pd or java).
#[tokio::test]
#[ignore = "only the isolated up-load lab on network 77"]
async fn private_fault_far_session_dropped() {
    assert_eq!(NETWORK, 77);
    let fixture = Arc::new(store::Fixture::open().await);
    let control = router(&fixture).await;
    let _report = OnFailure(control.diagnostics());
    pools(&control, 2, "exploratory").await;
    let address = open(&control).await;
    let far = far_router();
    let (mut sink, remote) = fault_sink(far).await;
    let target = remote.hash();
    send(&address, &mut sink, target, &format!("c-{far} before")).await;
    let before = discards(&control);
    sink.command("RESTART").await;
    expect(&mut sink, "RESTARTED").await;
    send_until_answered(&address, &mut sink, target, &format!("c-{far} after")).await;
    changed(&format!("c-{far}"), before, discards(&control));
    sink.command("QUIT").await;
    assert!(sink.child.wait().await.unwrap().success());
    control.shutdown().await.unwrap();
}

/// Scenario g: Weaver restarts at once with its identity while the
/// reference routers still hold its links and transit tunnels. `LAB_CLIENTS`
/// names the sink's router.
#[tokio::test]
#[ignore = "only the isolated up-load lab on network 77"]
async fn private_fault_quick_restart() {
    assert_eq!(NETWORK, 77);
    let fixture = Arc::new(store::Fixture::open().await);
    let control = router(&fixture).await;
    let _first = OnFailure(control.diagnostics());
    pools(&control, 2, "g first exploratory").await;
    let address = open(&control).await;
    let far = far_router();
    let (mut sink, remote) = endpoint(far).await;
    Peer::published(&remote.hash()).await;
    let target = remote.hash();
    send(&address, &mut sink, target, &format!("g-{far} first")).await;
    expect(&mut sink, "OK").await;
    drop(address);
    control.shutdown().await.unwrap();
    let again = router(&fixture).await;
    let _restarted = OnFailure(again.diagnostics());
    pools(&again, 2, "g restarted exploratory").await;
    let address = open(&again).await;
    send(&address, &mut sink, target, &format!("g-{far} restarted")).await;
    expect(&mut sink, "OK").await;
    sink.command("QUIT").await;
    assert!(sink.child.wait().await.unwrap().success());
    again.shutdown().await.unwrap();
}

/// Scenario b: the far router restarts with its keys while Weaver holds
/// links, tunnels and a garlic session through it. `LAB_CLIENTS` names it.
#[tokio::test]
#[ignore = "only the isolated up-load lab on network 77"]
async fn private_fault_far_restart() {
    assert_eq!(NETWORK, 77);
    let fixture = Arc::new(store::Fixture::open().await);
    let control = router(&fixture).await;
    let _report = OnFailure(control.diagnostics());
    pools(&control, 2, "exploratory").await;
    let address = open(&control).await;
    let far = far_router();
    let (mut sink, remote) = fault_sink(far).await;
    send(
        &address,
        &mut sink,
        remote.hash(),
        &format!("b-{far} before"),
    )
    .await;
    let before = discards(&control);
    let restarted = tokio::process::Command::new("python3")
        .current_dir(
            env!("CARGO_MANIFEST_DIR")
                .rsplit_once("/tests/interop")
                .unwrap()
                .0,
        )
        .args(["-B", "tests/interop/lab.py", "restart", far])
        .status()
        .await
        .unwrap();
    assert!(restarted.success(), "lab.py restart {far} failed");
    // The sink's SAM session ended with its router; its sidecar only exits.
    sink.command("QUIT").await;
    sink.child.wait().await.unwrap();
    let (mut sink, remote) = fault_sink(far).await;
    send(
        &address,
        &mut sink,
        remote.hash(),
        &format!("b-{far} after"),
    )
    .await;
    changed(&format!("b-{far}"), before, discards(&control));
    pools(&control, 5, &format!("b-{far} pools after")).await;
    sink.command("QUIT").await;
    assert!(sink.child.wait().await.unwrap().success());
    control.shutdown().await.unwrap();
}
