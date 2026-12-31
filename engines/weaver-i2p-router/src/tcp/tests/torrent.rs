// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Manual interop on network 77. Both endpoints possess one verified piece
//! of a two-piece synthetic torrent. Exchange each piece over the stream
//! and verify its digest independently of the other endpoint.

use super::*;
use crate::{
    address::{Options, RouterHandle, Shape, transport::Requests},
    directory::{Directory, Verified},
    names::Names,
    tunnels::Pool,
};
use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY as SHA1, digest};
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdout, Command},
};

#[test]
#[ignore = "requires the isolated router lab"]
fn private_torrent_i2pd() {
    run(LabRouter::I2pd, LabRouter::Java)
}

#[test]
#[ignore = "requires the isolated router lab"]
fn private_torrent_java() {
    run(LabRouter::Java, LabRouter::I2pd)
}

pub(crate) mod multi;
mod path;
use crate::tunnels::Transport;

#[test]
#[ignore = "manual idle measurement with up-multi on isolated network 77"]
fn private_idle_tcp() {
    measure_idle(None, crate::udp::fixture::Carrier::Sidecar)
}

#[test]
#[ignore = "manual idle measurement with up-multi on isolated network 77"]
fn private_idle_udp() {
    measure_idle(Some(1360), crate::udp::fixture::Carrier::Sidecar)
}

#[test]
#[ignore = "manual idle measurement with up-multi on isolated network 77"]
fn private_idle_wireguard() {
    measure_idle(Some(1360), crate::udp::fixture::Carrier::WireGuard)
}

#[test]
#[ignore = "manual full idle lifecycle on isolated network 77"]
fn private_idle_lifecycle() {
    idle_lifecycle(None);
}

#[test]
#[ignore = "manual SSU2 idle lifecycle on isolated network 77"]
fn private_idle_lifecycle_udp() {
    idle_lifecycle(Some(1360));
}

fn idle_lifecycle(mtu: Option<u16>) {
    multi::observe_driver(
        mtu,
        crate::udp::fixture::Carrier::Sidecar,
        |handle, mut status| async move {
            let start = status
                .wait_for(|s| {
                    s.builds.inbound > 0 && s.builds.outbound > 0 && s.builds.pending == 0
                })
                .await
                .unwrap()
                .clone();
            if mtu.is_some() {
                assert!(start.udp_links > 0);
            } else {
                assert!(start.tcp_links > 0);
            }
            let mut sampler = Command::new("python3")
                .args(["-B", "tests/interop/measure.py"])
                .env("WEAVER_I2P_IDLE_LIFECYCLE", "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            assert_eq!(
                sampler.stdout.take().unwrap().read_u8().await.unwrap(),
                b'+'
            );
            // Both snapshots run on the sole Tokio worker. Every park
            // between them has returned, including spurious returns.
            // This excludes verifier threads and is separate from the
            // process scheduler counters collected by the sampler.
            let runtime = tokio::runtime::Handle::current();
            assert!(matches!(
                runtime.runtime_flavor(),
                tokio::runtime::RuntimeFlavor::CurrentThread
            ));
            let metrics = runtime.metrics();
            let initial_wakes = status.borrow().maintenance_wakeups;
            let baseline = metrics.worker_park_count(0);
            let now = Instant::now();
            let end = status
                .wait_for(|s| s.state == crate::driver::State::Idle)
                .await
                .unwrap()
                .clone();
            let elapsed = now.elapsed().as_secs_f64();
            let parks = metrics.worker_park_count(0) - baseline;
            sampler.stdin.take().unwrap().write_all(b"+").await.unwrap();
            let result = sampler.wait().await.unwrap();
            let wakes = end.maintenance_wakeups - initial_wakes;
            eprintln!(
                "full idle lifecycle seconds={elapsed:.3} tokio_parks={parks} tokio_parks_per_s={:.6} maintenance={wakes} renewals={} rejected={} expired={}",
                parks as f64 / elapsed,
                end.builds.success - start.builds.success,
                end.builds.rejected,
                end.builds.timeout
            );
            assert!(result.success());
            assert_eq!(end.tcp_links + end.udp_links, 0);
            assert_eq!(end.builds.inbound + end.builds.outbound, 0);
            // A disconnected router can also be quiet. Require successful
            // replacement builds during the full idle interval.
            assert!(end.builds.success - start.builds.success >= 2);
            assert!((wakes as f64) < elapsed);
            assert!(
                parks > 0 && parks as f64 <= elapsed,
                "expected 0 < Tokio parks/s <= 1"
            );
            drop(handle);
        },
    );
}

fn measure_idle(mtu: Option<u16>, carrier: crate::udp::fixture::Carrier) {
    multi::observe_driver(mtu, carrier, |handle, mut status| async move {
        // Require live paths both ways. The idle pool can shrink to one
        // per direction before four builds have ever succeeded.
        let before = status
            .wait_for(|s| s.builds.inbound > 0 && s.builds.outbound > 0 && s.builds.pending == 0)
            .await
            .unwrap()
            .clone();
        let start = Instant::now();
        let sample = Command::new("python3")
            .args(["-B", "tests/interop/measure.py"])
            .kill_on_drop(true)
            .status()
            .await
            .unwrap();
        assert!(sample.success());
        let last = status.borrow();
        assert!(last.builds.inbound > 0 && last.builds.outbound > 0);
        assert!(if mtu.is_some() {
            last.udp_links > 0
        } else {
            last.tcp_links > 0
        });
        eprintln!(
            "linked idle paths in/out {}/{} to {}/{} maintenance wakeups={} over {:.6} s",
            before.builds.inbound,
            before.builds.outbound,
            last.builds.inbound,
            last.builds.outbound,
            last.maintenance_wakeups - before.maintenance_wakeups,
            start.elapsed().as_secs_f64()
        );
        drop(handle);
    });
}

#[test]
#[ignore = "requires up-udp on the isolated lab"]
fn private_udp_i2pd() {
    exercise(LabRouter::I2pd, LabRouter::Java, Some(1360))
}
#[test]
#[ignore = "requires up-udp on the isolated lab"]
fn private_udp_java() {
    exercise(LabRouter::Java, LabRouter::I2pd, Some(1280))
}

fn run(client: LabRouter, floodfill: LabRouter) {
    exercise(client, floodfill, None)
}

fn exercise(client: LabRouter, floodfill: LabRouter, udp: Option<u16>) {
    let (_, record) = pipe::peer(floodfill);
    let directory = Verified::parse(record.into(), wall(&Lab).unwrap()).unwrap();
    let (net, wire) = pipe::peer(client);
    let peer = Verified::parse(wire.into(), wall(&Lab).unwrap()).unwrap();
    assert!(
        directory.is_floodfill(),
        "refresh the private lab's floodfill records"
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (net, stats) = if let Some(max) = udp {
            let child = Command::new("python3")
                .args(["-B", "tests/interop/lab.py", "udp", client.name()])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let (net, stats) = crate::udp::fixture::route(client.endpoint(), child, max)
                .await
                .unwrap();
            (net, Some(stats))
        } else {
            (net, None)
        };
        let budget = Budget::new(64).unwrap();
        let caps = net.capabilities();
        let generation = caps.borrow().generation;
        let (_live, rx) = watch::channel(());
        let workers = Arc::new(worker::Workers::new(budget.clone()).unwrap());
        let (handle, requests) =
            Requests::bind(budget.clone(), caps, generation, 8, workers, rx).unwrap();
        tokio::select! {
            _=network(requests,net,peer,directory,budget)=>panic!("driver ended"),
            _=application(handle,client,1)=>{}
        }
        if let Some(stats) = stats {
            assert!(
                stats.sent() > 0
                    && stats.received() > 0
                    && stats.largest() <= usize::from(udp.unwrap())
            );
            eprintln!(
                "{client} WireGuard datagrams sent {} received {} largest {}",
                stats.sent(),
                stats.received(),
                stats.largest()
            );
        }
    })
}

async fn network(
    mut requests: Requests,
    net: Arc<dyn RouterNet>,
    peer: Verified,
    directory: Verified,
    budget: Budget,
) {
    let mut env = Lab;
    let mut addr = requests.next(Lab).await.unwrap();
    let owner = addr.owner();
    let caps = net.capabilities().borrow().clone();
    let (local, key, keys) = crate::recovery::tests::test_identity(&mut env, &caps);
    let tcp = Tcp::new(
        net,
        ROUTE,
        &env,
        budget.clone(),
        Limits::default(),
        local.clone(),
        key,
    )
    .await
    .unwrap();
    let mut link =
        path::Path::open(&tcp, &peer, local, keys, caps.ipv4.unwrap().udp_payload_max).await;
    let mut dir = Directory::new(budget.clone()).unwrap();
    let mut replay =
        crate::relay::data::replay::Filter::endpoints(&budget, crate::budget::Class::Control)
            .unwrap();
    let mut pool = Pool::new(tcp.hash(), link.generation(), budget, 8).unwrap();
    let inbound = pool
        .build(&mut env, owner, &[&peer], None, &mut link)
        .unwrap();
    link.flush().await;
    let raw = link
        .next(MessageType::ShortTunnelBuild)
        .await
        .pop()
        .unwrap();
    let reply = Message::parse(Header::Short, &raw, 2048).unwrap();
    assert!(pool.finish(&env, &link, None, &reply).unwrap() == inbound);
    let outbound = pool
        .build(&mut env, owner, &[&peer], Some(inbound), &mut link)
        .unwrap();
    link.flush().await;
    dir.bootstrap(directory).unwrap();
    let mut setup = false;
    loop {
        let mut sender = Lab;
        tokio::select! {
            item=addr.next(&pool,&mut dir,&mut sender),if setup=>{
                let out=item.unwrap();
                assert_eq!(out.first_hop(),link.peer());
                let mut cursor=out.packets(&pool,env.now()).unwrap();
                while !cursor.is_empty(){
                    cursor.queue_next(&mut env,&mut link).unwrap();
                    link.flush().await;
                }
                out.sent(env.now());
            }
            batch=link.next(MessageType::TunnelData)=>{
                for packet in batch{
                    let data=Message::parse(Header::Short,&packet,1037).unwrap();
                    let mut body:[u8;1028]=data.payload.try_into().unwrap();
                    let mut build=None;
                    pool.receive(&env,replay.keyed(&mut Lab).unwrap(),&link,&mut body,|source,path,msg|{
                        assert_eq!(source,owner);
                        assert!(path==inbound);
                        if !setup{build=Some(msg.encode(Header::Standard,2048).unwrap())}
                        else{addr.receive(&env,source,path,msg).unwrap()}
                    }).unwrap();
                    if let Some(raw)=build{
                        let reply=Message::parse(Header::Standard,&raw,2048).unwrap();
                        assert!(pool.finish(&env,&link,Some(inbound),&reply).unwrap()==outbound);
                        addr.attach(&pool,&env,&[inbound],&[outbound]).unwrap();
                        setup=true;
                        eprintln!("address tunnels established");
                    }
                }
            }
        }
    }
}

pub(crate) struct Peer {
    pub(crate) child: Child,
    reader: BufReader<ChildStdout>,
    writer: tokio::process::ChildStdin,
}
impl Peer {
    pub(crate) async fn start(client: LabRouter) -> Self {
        let child = Command::new("python3")
            .current_dir(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .ancestors()
                    .find(|dir| dir.ends_with("weaver-i2p-router"))
                    .unwrap(),
            )
            .args(["-B", "tests/interop/lab.py", "peer", client.name()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        Self::from_child(child)
    }
    /// A sidecar started with piped stdin and stdout.
    pub(crate) fn from_child(mut child: Child) -> Self {
        let reader = BufReader::new(child.stdout.take().unwrap());
        let writer = child.stdin.take().unwrap();
        Self {
            child,
            reader,
            writer,
        }
    }
    pub(crate) async fn published(hash: &crate::DestHash) {
        let mut publication = Command::new("python3")
            .current_dir(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .ancestors()
                    .find(|dir| dir.ends_with("weaver-i2p-router"))
                    .unwrap(),
            )
            .args(["-B", "tests/interop/lab.py", "published"])
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let key = data_encoding::BASE32_NOPAD
            .encode(hash.as_bytes())
            .to_ascii_lowercase();
        publication
            .stdin
            .take()
            .unwrap()
            .write_all(key.as_bytes())
            .await
            .unwrap();
        assert!(publication.wait().await.unwrap().success());
        eprintln!("SAM destination published at floodfill");
    }
    pub(crate) async fn line(&mut self) -> String {
        let mut line = String::new();
        (&mut self.reader)
            .take(2048)
            .read_line(&mut line)
            .await
            .unwrap();
        assert!(
            line.ends_with('\n'),
            "sidecar exited or sent oversized line"
        );
        line.pop();
        line
    }
    pub(crate) async fn command(&mut self, cmd: &str) {
        self.writer
            .write_all(format!("{cmd}\n").as_bytes())
            .await
            .unwrap()
    }
}

fn info_hash() -> [u8; 20] {
    let mut info = b"d6:lengthi2048e4:name8:lab.data12:piece lengthi1024e6:pieces40:".to_vec();
    for byte in b"AB" {
        info.extend_from_slice(digest(&SHA1, &[*byte; 1024]).as_ref());
    }
    info.push(b'e');
    digest(&SHA1, &info).as_ref().try_into().unwrap()
}

const ID: &str = "WWWWWWWWWWWWWWWWWWWW";

async fn application(handle: RouterHandle, client: LabRouter, length: u8) {
    let shape = Shape {
        quantity: 1,
        length,
        variance: 0,
    };
    let address = handle
        .open_address(Options {
            inbound: shape,
            outbound: shape,
        })
        .await
        .unwrap();
    eprintln!("signed LeaseSet acknowledged");
    let mut listener = address.listen().await.unwrap();
    let mut peer = Peer::start(client).await;
    let ready = peer.line().await;
    let remote = I2P.decode(ready.strip_prefix("READY ").unwrap()).unwrap();
    let hash = crate::names::destination(&remote).unwrap();
    if client == LabRouter::Java {
        Peer::published(&hash).await;
    }
    let call = async |peer: &mut Peer, listener: &mut crate::address::Listener| {
        peer.command(&format!("CALL {}", I2P.encode(address.local().unwrap().0)))
            .await;
        let (sender, inbound) = tokio::select! {
            result=listener.accept()=>result.unwrap(),
            status=peer.child.wait()=>panic!("reference caller ended: {status:?}"),
        };
        assert_eq!(sender, hash);
        transfer(inbound.stream).await;
        assert!(peer.line().await == "OK");
        eprintln!("{client} inbound exchanged both verified pieces");
    };
    if client == LabRouter::I2pd {
        call(&mut peer, &mut listener).await;
    }
    let mut names = Names::new(&Budget::new(64).unwrap()).unwrap();
    names.set("tracker.i2p", hash).unwrap();
    peer.command("TRACKER").await;
    assert!(peer.line().await == "ACCEPTING");
    // The external leg's SAM STREAM CONNECT does not specify a remote port.
    let mut tracker = tokio::select! {
        result=address.connect_first(names.resolve("tracker.i2p").unwrap(),0, weaver_i2p_proto::session::Caller::SHARED, weaver_i2p_proto::session::FirstBytes::NONE)=>result.unwrap().stream,
        status=peer.child.wait()=>panic!("reference tracker ended: {status:?}"),
    };
    eprintln!("{client} tracker stream up");
    let quoted = info_hash()
        .iter()
        .map(|byte| format!("%{byte:02X}"))
        .collect::<String>();
    let request = format!(
        "GET /announce?info_hash={quoted}&peer_id={ID}&compact=1&port=1&uploaded=0&downloaded=0&left=1024&event=started HTTP/1.1\r\nHost: tracker.i2p\r\nConnection: close\r\n\r\n"
    );
    tracker.write_all(request.as_bytes()).await.unwrap();
    let mut reply = Vec::new();
    tracker.take(4096).read_to_end(&mut reply).await.unwrap();
    assert!(reply.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(
        reply.ends_with(
            &[
                b"d8:intervali300e5:peers32:".as_slice(),
                hash.as_bytes(),
                b"e"
            ]
            .concat()
        )
    );
    assert!(peer.line().await == "OK");
    eprintln!("{client} compact announce returned expected peer");
    peer.command("PEER").await;
    assert!(peer.line().await == "ACCEPTING");
    transfer(
        address
            .connect(
                &remote,
                0,
                weaver_i2p_proto::session::Caller::SHARED,
                weaver_i2p_proto::session::FirstBytes::NONE,
            )
            .await
            .unwrap()
            .stream,
    )
    .await;
    assert!(peer.line().await == "OK");
    eprintln!("{client} outbound exchanged both verified pieces");
    if client == LabRouter::Java {
        call(&mut peer, &mut listener).await;
    }
    peer.command("QUIT").await;
    assert!(peer.child.wait().await.unwrap().success());
}

async fn frame(stream: &mut Stream, out: &[u8], expected: usize) -> Vec<u8> {
    stream.write_u32(out.len() as u32).await.unwrap();
    stream.write_all(out).await.unwrap();
    assert_eq!(stream.read_u32().await.unwrap() as usize, expected);
    let mut received = vec![0; expected];
    stream.read_exact(&mut received).await.unwrap();
    received
}

async fn transfer(mut stream: Stream) {
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    hello[28..48].copy_from_slice(&info_hash());
    hello[48..].copy_from_slice(ID.as_bytes());
    stream.write_all(&hello).await.unwrap();
    let mut remote = [0; 68];
    stream.read_exact(&mut remote).await.unwrap();
    assert!(remote[..48] == hello[..48] && remote[48..] != hello[48..]);
    assert_eq!(frame(&mut stream, &[5, 64], 2).await, [5, 128]);
    for byte in [2, 1] {
        assert_eq!(frame(&mut stream, &[byte], 1).await, [byte]);
    }
    let mut request = [0; 13];
    request[0] = 6;
    request[9..].copy_from_slice(&1024u32.to_be_bytes());
    let other = frame(&mut stream, &request, 13).await;
    request[4] = 1;
    assert_eq!(other, request);
    let mut piece = vec![0; 9];
    piece[0] = 7;
    piece[4] = 1;
    piece.extend_from_slice(&[b'B'; 1024]);
    let got = frame(&mut stream, &piece, 1033).await;
    assert_eq!(got[..9], [7, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(
        digest(&SHA1, &got[9..]).as_ref(),
        digest(&SHA1, &[b'A'; 1024]).as_ref()
    );
}
