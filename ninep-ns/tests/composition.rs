use ninep_client::ClientCore;
use ninep_client::CloseReason as ClientCloseReason;
use ninep_client::Completion;
use ninep_client::Limits as ClientLimits;
use ninep_ns::LocalBackendTarget;
use ninep_ns::LocalTargetLimits;
use ninep_ns::MountFlags;
use ninep_ns::MountMode;
use ninep_ns::Namespace;
use ninep_ns::NamespaceBackend;
use ninep_ns::NamespaceBackendLimits;
use ninep_ns::NamespaceLimits;
use ninep_ns::RemoteClientTarget;
use ninep_ns::RemoteTargetConfig;
use ninep_ns::TargetId;
use ninep_server::CloseReason as ServerCloseReason;
use ninep_server::HelloBackend;
use ninep_server::Limits as ServerLimits;
use ninep_server::ServerCore;
use ninep_wire::NOFID;
use ninep_wire::NOTAG;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use std::collections::BTreeMap;

/// Drives sans-IO packets between a `RemoteClientTarget` inside `NamespaceBackend` and a
/// downstream `ServerCore<HelloBackend>`.
fn pump_remote_sans_io(
    proxy: &mut ServerCore<NamespaceBackend>,
    target_id: TargetId,
    downstream: &mut ServerCore<HelloBackend>,
) {
    for _ in 0..32 {
        let mut progressed = false;

        if let Some(target) = proxy.backend_mut().target_mut(target_id) {
            if let Some((fid, bytes)) = target.outbound_front() {
                let pkt = Packet::decode(bytes).expect("remote outbound packet decodes");
                let len = bytes.len();
                target.outbound_written(fid, len).unwrap();
                downstream.receive(pkt).unwrap();
                progressed = true;
            }
            if target.drive(16) > 0 {
                progressed = true;
            }
        }

        if downstream.poll_backend(16) > 0 {
            progressed = true;
        }

        if let Some((fid, bytes)) = downstream.front() {
            let pkt = Packet::decode(bytes).expect("downstream reply decodes");
            let len = bytes.len();
            downstream.written(fid, len).unwrap();
            if let Some(target) = proxy.backend_mut().target_mut(target_id) {
                let _ = target.inbound_receive(pkt);
                let _ = target.drive(16);
            }
            progressed = true;
        }

        if proxy.poll_backend(16) > 0 {
            progressed = true;
        }

        if !progressed {
            break;
        }
    }
}

/// Pumps upstream `ClientCore` <-> `ServerCore<NamespaceBackend>` plus two remote downstream
/// `ServerCore<HelloBackend>` instances purely in memory (works in both `std` and `no_std`!).
fn call_through_proxy(
    upstream: &mut ClientCore,
    proxy: &mut ServerCore<NamespaceBackend>,
    remotes: &mut [(TargetId, ServerCore<HelloBackend>)],
    request: &Request,
) -> Reply {
    let req_id = upstream.submit(request).unwrap();
    for _ in 0..64 {
        if let Some((fid, bytes)) = upstream.front() {
            let pkt = Packet::decode(bytes).unwrap();
            let len = bytes.len();
            upstream.written(fid, len).unwrap();
            proxy.receive(pkt).unwrap();
        }

        for (tid, downstream) in remotes.iter_mut() {
            pump_remote_sans_io(proxy, *tid, downstream);
        }

        let _ = proxy.poll_backend(16);

        if let Some((fid, bytes)) = proxy.front() {
            let pkt = Packet::decode(bytes).unwrap();
            let len = bytes.len();
            proxy.written(fid, len).unwrap();
            upstream.receive(pkt).unwrap();
        }

        while let Some(comp) = upstream.completion() {
            if let Completion::Replied { id, reply } = comp
                && id == req_id
            {
                return reply;
            }
        }
    }
    panic!("request {request:?} did not complete within pump bound");
}

fn negotiate_upstream(upstream: &mut ClientCore, proxy: &mut ServerCore<NamespaceBackend>) {
    let vid = upstream.begin_version(8192).unwrap();
    let (fid, bytes) = upstream.front().unwrap();
    let pkt = Packet::decode(bytes).unwrap();
    let len = bytes.len();
    upstream.written(fid, len).unwrap();
    proxy.receive(pkt).unwrap();

    let (sfid, sbytes) = proxy.front().unwrap();
    let spkt = Packet::decode(sbytes).unwrap();
    let slen = sbytes.len();
    proxy.written(sfid, slen).unwrap();
    upstream.receive(spkt).unwrap();

    assert!(matches!(
        upstream.completion(),
        Some(Completion::Replied {
            id,
            reply: Reply::Version { .. }
        }) if id == vid
    ));
}

#[test]
fn mixed_local_and_remote_composition_qid_uniqueness_dotdot_and_fault_isolation() {
    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    let local_id = TargetId(1);
    let remote1_id = TargetId(2);
    let remote2_id = TargetId(3);

    ns.mount(
        "/",
        local_id,
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/remote1",
        remote1_id,
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/remote2",
        remote2_id,
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(
            local_id,
            Box::new(LocalBackendTarget::new(HelloBackend, LocalTargetLimits::default()).unwrap()),
        )
        .unwrap();
    backend
        .register_target(
            remote1_id,
            Box::new(RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap()),
        )
        .unwrap();
    backend
        .register_target(
            remote2_id,
            Box::new(RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap()),
        )
        .unwrap();

    let mut proxy = ServerCore::new(backend, ServerLimits::default()).unwrap();
    let mut remotes = [
        (
            remote1_id,
            ServerCore::new(HelloBackend, ServerLimits::default()).unwrap(),
        ),
        (
            remote2_id,
            ServerCore::new(HelloBackend, ServerLimits::default()).unwrap(),
        ),
    ];

    // Complete remote handshakes before upstream traffic.
    for (tid, downstream) in &mut remotes {
        pump_remote_sans_io(&mut proxy, *tid, downstream);
        assert!(proxy.backend().target(*tid).unwrap().is_healthy());
        assert!(proxy.backend().target(*tid).unwrap().root_qid().is_some());
    }

    let mut upstream = ClientCore::new(ClientLimits::default()).unwrap();
    negotiate_upstream(&mut upstream, &mut proxy);

    // Attach root.
    let attach = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Attach {
            fid: 1,
            afid: NOFID,
            uname: String::from("glenda"),
            aname: String::from("/"),
        },
    );
    assert!(matches!(attach, Reply::Attach { .. }));

    // Walk all three `hello` files (local `/hello`, remote `/remote1/hello`, remote `/remote2/hello`).
    let w_local = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![String::from("hello")],
        },
    );
    let qid_local = match w_local {
        Reply::Walk { qids } => {
            assert_eq!(qids.len(), 1);
            qids[0].clone()
        }
        other => panic!("unexpected local walk: {other:?}"),
    };

    let w_r1 = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Walk {
            fid: 1,
            newfid: 3,
            names: vec![String::from("remote1"), String::from("hello")],
        },
    );
    let qid_r1 = match w_r1 {
        Reply::Walk { qids } => {
            assert_eq!(qids.len(), 2);
            qids[1].clone()
        }
        other => panic!("unexpected remote1 walk: {other:?}"),
    };

    // Walk into `/remote1` (directory) and then walk `..` BACK OUT of `/remote1` into `/remote2/hello`!
    let w_r1_dir = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Walk {
            fid: 1,
            newfid: 5,
            names: vec![String::from("remote1")],
        },
    );
    assert!(matches!(w_r1_dir, Reply::Walk { qids } if qids.len() == 1));

    let w_r2 = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Walk {
            fid: 5,
            newfid: 4,
            names: vec![
                String::from(".."),
                String::from("remote2"),
                String::from("hello"),
            ],
        },
    );
    let qid_r2 = match w_r2 {
        Reply::Walk { qids } => {
            assert_eq!(qids.len(), 3);
            qids[2].clone()
        }
        other => panic!("unexpected remote2 dotdot walk: {other:?}"),
    };

    // Qid uniqueness across local + two remote identical `HelloBackend` mounts!
    assert_ne!(qid_local.path, qid_r1.path);
    assert_ne!(qid_local.path, qid_r2.path);
    assert_ne!(qid_r1.path, qid_r2.path);

    // Open and read `/remote1/hello` and verify exact bytes.
    assert!(matches!(
        call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Open { fid: 3, mode: 0 },
        ),
        Reply::Open { .. }
    ));
    let r1_bytes = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Read {
            fid: 3,
            offset: 0,
            count: 64,
        },
    );
    assert_eq!(
        r1_bytes,
        Reply::Read {
            data: b"hello world\n".to_vec()
        }
    );

    // Read-only enforcement on `/remote1/hello`: Twrite refused before forwarding.
    assert!(matches!(
        call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Write {
                fid: 3,
                offset: 0,
                data: b"nope".to_vec(),
            },
        ),
        Reply::Error { .. }
    ));

    // Fault isolation: disconnect remote1; ops on remote1 fail while local `/` and remote2 succeed!
    proxy
        .backend_mut()
        .target_mut(remote1_id)
        .unwrap()
        .disconnect();
    assert!(!proxy.backend().target(remote1_id).unwrap().is_healthy());

    let r1_after = call_through_proxy(
        &mut upstream,
        &mut proxy,
        &mut remotes,
        &Request::Read {
            fid: 3,
            offset: 0,
            count: 64,
        },
    );
    assert!(matches!(r1_after, Reply::Error { .. }));

    // Sibling local `/hello` and remote `/remote2/hello` continue serving unaffected!
    assert!(matches!(
        call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Open { fid: 2, mode: 0 },
        ),
        Reply::Open { .. }
    ));
    assert_eq!(
        call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Read {
                fid: 2,
                offset: 0,
                count: 64,
            },
        ),
        Reply::Read {
            data: b"hello world\n".to_vec()
        }
    );

    assert!(matches!(
        call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Open { fid: 4, mode: 0 },
        ),
        Reply::Open { .. }
    ));
    assert_eq!(
        call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Read {
                fid: 4,
                offset: 0,
                count: 64,
            },
        ),
        Reply::Read {
            data: b"hello world\n".to_vec()
        }
    );

    // Clean teardown leaves zero leaked fids/pending ops.
    for fid in [2, 3, 4, 5, 1] {
        let _ = call_through_proxy(
            &mut upstream,
            &mut proxy,
            &mut remotes,
            &Request::Clunk { fid },
        );
    }
    for (tid, downstream) in &mut remotes {
        pump_remote_sans_io(&mut proxy, *tid, downstream);
    }
    proxy.close(ServerCloseReason::PeerClosed);
    upstream.disconnect(ClientCloseReason::Disconnected);
    assert_eq!(proxy.backend().active_pending_ops(), 0);
}

#[cfg(feature = "std")]
mod std_transport_composition {
    use super::*;
    use ninep_ns::decode_stat_stream;
    use ninep_transport::Connection;
    use ninep_transport::DriverLimits;
    use ninep_transport::FrameDecoder;
    use ninep_transport::MemoryIo;
    use ninep_transport::NonblockingIo;
    use ninep_transport::TcpIo;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::time::Instant;

    fn run_end_to_end_over_io<I: NonblockingIo>(
        upstream_client_io: I,
        upstream_server_io: I,
        remote_client_io: I,
        remote_server_io: I,
    ) {
        let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
        let local_id = TargetId(10);
        let remote_id = TargetId(20);
        ns.mount(
            "/",
            local_id,
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
        ns.mount(
            "/",
            remote_id,
            "/",
            MountMode::After,
            MountFlags::read_only(),
        )
        .unwrap();
        ns.mount(
            "/rem",
            remote_id,
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();

        let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
        backend
            .register_target(
                local_id,
                Box::new(
                    LocalBackendTarget::new(HelloBackend, LocalTargetLimits::default()).unwrap(),
                ),
            )
            .unwrap();
        backend
            .register_target(
                remote_id,
                Box::new(RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap()),
            )
            .unwrap();

        let mut upstream_client = Connection::new(
            upstream_client_io,
            ClientCore::new(ClientLimits::default()).unwrap(),
            DriverLimits::default(),
        )
        .unwrap();
        let mut proxy_conn = Connection::new(
            upstream_server_io,
            ServerCore::new(backend, ServerLimits::default()).unwrap(),
            DriverLimits::default(),
        )
        .unwrap();
        let mut remote_server = Connection::new(
            remote_server_io,
            ServerCore::new(HelloBackend, ServerLimits::default()).unwrap(),
            DriverLimits::default(),
        )
        .unwrap();
        let mut remote_io = remote_client_io;
        let mut remote_dec = FrameDecoder::new(65_536).unwrap();

        fn pump_all<I: NonblockingIo>(
            client: &mut Connection<I, ClientCore>,
            proxy_conn: &mut Connection<I, ServerCore<NamespaceBackend>>,
            remote_server: &mut Connection<I, ServerCore<HelloBackend>>,
            remote_io: &mut I,
            remote_dec: &mut FrameDecoder,
            remote_id: TargetId,
        ) {
            let now = Instant::now();
            for _ in 0..16 {
                client.poll(now);
                proxy_conn.poll(now);
                remote_server.poll(now);
                // Pump RemoteClientTarget <-> remote_io
                if let Some(target) = proxy_conn.port_mut().backend_mut().target_mut(remote_id) {
                    if let Some((fid, bytes)) = target.outbound_front()
                        && let Ok(n) = remote_io.write(bytes)
                        && n > 0
                    {
                        target.outbound_written(fid, n).unwrap();
                    }
                    let mut buf = [0u8; 4096];
                    if let Ok(n) = remote_io.read(&mut buf)
                        && n > 0
                    {
                        let mut off = 0;
                        while off < n {
                            let feed = remote_dec.feed(&buf[off..n]).unwrap();
                            off += feed.consumed;
                            if let Some(pkt) = feed.packet {
                                target.inbound_receive(pkt).unwrap();
                            }
                            if feed.consumed == 0 {
                                break;
                            }
                        }
                    }
                    let _ = target.drive(16);
                }
            }
        }

        // Wait for RemoteClientTarget root handshake over the real transport.
        for _ in 0..64 {
            pump_all(
                &mut upstream_client,
                &mut proxy_conn,
                &mut remote_server,
                &mut remote_io,
                &mut remote_dec,
                remote_id,
            );
            if proxy_conn
                .port()
                .backend()
                .target(remote_id)
                .unwrap()
                .root_qid()
                .is_some()
            {
                break;
            }
        }
        assert!(
            proxy_conn
                .port()
                .backend()
                .target(remote_id)
                .unwrap()
                .root_qid()
                .is_some()
        );

        let vid = upstream_client.port_mut().begin_version(8192).unwrap();
        let mut got_ver = false;
        for _ in 0..32 {
            pump_all(
                &mut upstream_client,
                &mut proxy_conn,
                &mut remote_server,
                &mut remote_io,
                &mut remote_dec,
                remote_id,
            );
            while let Some(c) = upstream_client.port_mut().completion() {
                if matches!(c, Completion::Replied { id, reply: Reply::Version { .. } } if id == vid)
                {
                    got_ver = true;
                }
            }
            if got_ver {
                break;
            }
        }
        assert!(got_ver);

        let mut call = |req: &Request| -> Reply {
            let rid = upstream_client.port_mut().submit(req).unwrap();
            for _ in 0..64 {
                pump_all(
                    &mut upstream_client,
                    &mut proxy_conn,
                    &mut remote_server,
                    &mut remote_io,
                    &mut remote_dec,
                    remote_id,
                );
                while let Some(c) = upstream_client.port_mut().completion() {
                    if let Completion::Replied { id, reply } = c
                        && id == rid
                    {
                        return reply;
                    }
                }
            }
            panic!("request {req:?} timed out");
        };

        assert!(matches!(
            call(&Request::Attach {
                fid: 1,
                afid: NOFID,
                uname: String::from("glenda"),
                aname: String::from("/"),
            }),
            Reply::Attach { .. }
        ));

        // Open and read the union root directory `/` (two layers both containing `hello` -> dedup to 1!).
        assert!(matches!(
            call(&Request::Walk {
                fid: 1,
                newfid: 10,
                names: vec![],
            }),
            Reply::Walk { qids } if qids.is_empty()
        ));
        assert!(matches!(
            call(&Request::Open { fid: 10, mode: 0 }),
            Reply::Open { .. }
        ));
        let dir_bytes = match call(&Request::Read {
            fid: 10,
            offset: 0,
            count: 4096,
        }) {
            Reply::Read { data } => data,
            other => panic!("expected union dir Read, got {other:?}"),
        };
        let stats = decode_stat_stream(&dir_bytes).unwrap();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].name, "hello");

        // Walk `/rem/hello` over the remote transport and read its bytes.
        let rem_walk = call(&Request::Walk {
            fid: 1,
            newfid: 11,
            names: vec![String::from("rem"), String::from("hello")],
        });
        let rem_qid = match rem_walk {
            Reply::Walk { qids } => {
                assert_eq!(qids.len(), 2);
                qids[1].clone()
            }
            other => panic!("unexpected rem walk: {other:?}"),
        };
        assert_ne!(stats[0].qid.path, rem_qid.path);
        assert!(matches!(
            call(&Request::Open { fid: 11, mode: 0 }),
            Reply::Open { .. }
        ));
        assert_eq!(
            call(&Request::Read {
                fid: 11,
                offset: 0,
                count: 64,
            }),
            Reply::Read {
                data: b"hello world\n".to_vec()
            }
        );

        let _ = call(&Request::Clunk { fid: 10 });
        let _ = call(&Request::Clunk { fid: 11 });
        let _ = call(&Request::Clunk { fid: 1 });
        pump_all(
            &mut upstream_client,
            &mut proxy_conn,
            &mut remote_server,
            &mut remote_io,
            &mut remote_dec,
            remote_id,
        );
        upstream_client.close();
        proxy_conn.close();
        remote_server.close();
        let _ = remote_io.close();
    }

    #[test]
    fn composition_over_memory_io_tiny_ring() {
        let (uc, us) = MemoryIo::pair(64).unwrap();
        let (rc, rs) = MemoryIo::pair(64).unwrap();
        run_end_to_end_over_io(uc, us, rc, rs);
    }

    #[test]
    fn composition_over_tcp_io() {
        let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let uc = TcpStream::connect(l1.local_addr().unwrap()).unwrap();
        let (us, _) = l1.accept().unwrap();

        let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let rc = TcpStream::connect(l2.local_addr().unwrap()).unwrap();
        let (rs, _) = l2.accept().unwrap();

        run_end_to_end_over_io(
            TcpIo::new(uc).unwrap(),
            TcpIo::new(us).unwrap(),
            TcpIo::new(rc).unwrap(),
            TcpIo::new(rs).unwrap(),
        );
    }

    #[cfg(unix)]
    #[test]
    fn composition_over_unix_io() {
        use ninep_transport::UnixIo;
        use std::os::unix::net::UnixStream;

        let (uc, us) = UnixStream::pair().unwrap();
        let (rc, rs) = UnixStream::pair().unwrap();
        run_end_to_end_over_io(
            UnixIo::new(uc).unwrap(),
            UnixIo::new(us).unwrap(),
            UnixIo::new(rc).unwrap(),
            UnixIo::new(rs).unwrap(),
        );
    }
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn range(&mut self, n: usize) -> usize {
        (self.next_u64() as usize) % n
    }
}

/// Stateful randomized fuzzing of `NamespaceBackend` across mixed local and sans-IO remote targets
/// (runs in BOTH `std` and `--no-default-features`!).
#[test]
fn stateful_randomized_namespace_backend_fuzz() {
    let mut rng = Rng::new(0x9e37_79b9_7f4a_7c15);

    for session in 0..80u64 {
        let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
        let t_local = TargetId(1);
        let t_remote = TargetId(2);
        ns.mount(
            "/",
            t_local,
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
        ns.mount(
            "/rem",
            t_remote,
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();

        let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
        backend
            .register_target(
                t_local,
                Box::new(
                    LocalBackendTarget::new(HelloBackend, LocalTargetLimits::default()).unwrap(),
                ),
            )
            .unwrap();
        backend
            .register_target(
                t_remote,
                Box::new(RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap()),
            )
            .unwrap();

        let mut proxy = ServerCore::new(backend, ServerLimits::default()).unwrap();
        let mut downstream = ServerCore::new(HelloBackend, ServerLimits::default()).unwrap();
        pump_remote_sans_io(&mut proxy, t_remote, &mut downstream);

        // Negotiate Tversion on proxy directly.
        proxy
            .receive(
                Request::Version {
                    msize: 8192,
                    version: String::from("9P2000"),
                }
                .to_packet(NOTAG)
                .unwrap(),
            )
            .unwrap();
        let (fid, bytes) = proxy.front().unwrap();
        let len = bytes.len();
        proxy.written(fid, len).unwrap();

        let mut next_tag: u16 = 1;
        let mut known_qids: BTreeMap<String, u64> = BTreeMap::new();
        let mut active_tags: Vec<u16> = Vec::new();
        let mut live_fids: Vec<u32> = Vec::new();

        // Attach root fid 1.
        proxy
            .receive(
                Request::Attach {
                    fid: 1,
                    afid: NOFID,
                    uname: String::from("glenda"),
                    aname: String::from("/"),
                }
                .to_packet(next_tag)
                .unwrap(),
            )
            .unwrap();
        next_tag += 1;
        pump_remote_sans_io(&mut proxy, t_remote, &mut downstream);
        while let Some((ofid, bytes)) = proxy.front() {
            let len = bytes.len();
            proxy.written(ofid, len).unwrap();
        }
        live_fids.push(1);

        let paths: &[&[&str]] = &[
            &["hello"],
            &["rem", "hello"],
            &["rem"],
            &[".."],
            &["rem", "..", "hello"],
            &["nonexistent"],
            &["rem", "missing"],
            &[],
        ];

        for _step in 0..45 {
            if proxy.close_reason().is_some() {
                break;
            }
            let tag = next_tag;
            next_tag = next_tag.wrapping_add(1).max(1);

            let req = match rng.range(10) {
                0..=2 => {
                    // Walk
                    let base = live_fids[rng.range(live_fids.len())];
                    let newfid = 2 + (rng.range(12) as u32);
                    let w = paths[rng.range(paths.len())];
                    Request::Walk {
                        fid: base,
                        newfid,
                        names: w.iter().map(|s| String::from(*s)).collect(),
                    }
                }
                3 => {
                    // Open (including forbidden write modes on read-only mounts!)
                    let f = live_fids[rng.range(live_fids.len())];
                    let mode = [0u8, 1, 2, 0x10, 0x40][rng.range(5)];
                    Request::Open { fid: f, mode }
                }
                4 => {
                    // Read
                    let f = live_fids[rng.range(live_fids.len())];
                    Request::Read {
                        fid: f,
                        offset: [0u64, 5, 12, 99][rng.range(4)],
                        count: [0u32, 6, 64, 4096][rng.range(4)],
                    }
                }
                5 => {
                    // Write (must always fail on read-only mounts!)
                    let f = live_fids[rng.range(live_fids.len())];
                    Request::Write {
                        fid: f,
                        offset: 0,
                        data: b"x".to_vec(),
                    }
                }
                6 => {
                    // Stat
                    let f = live_fids[rng.range(live_fids.len())];
                    Request::Stat { fid: f }
                }
                7 => {
                    // Clunk a non-root fid
                    let f = 2 + (rng.range(12) as u32);
                    Request::Clunk { fid: f }
                }
                8 if !active_tags.is_empty() => {
                    // Flush
                    let oldtag = active_tags[rng.range(active_tags.len())];
                    Request::Flush { oldtag }
                }
                _ => {
                    // Mid-flight unmount or disconnect on some sessions
                    if session % 7 == 0 {
                        let _ = proxy.backend_mut().namespace_mut().unmount("/rem", None);
                    } else if session % 11 == 0
                        && let Some(t) = proxy.backend_mut().target_mut(t_remote)
                    {
                        t.disconnect();
                    }
                    Request::Stat { fid: 1 }
                }
            };

            let is_write_attempt = matches!(req, Request::Write { .. });
            let is_walk_local_hello = matches!(
                &req,
                Request::Walk { fid: 1, names, .. } if names == &["hello"]
            );
            let is_walk_rem_hello = matches!(
                &req,
                Request::Walk { fid: 1, names, .. } if names == &["rem", "hello"]
            );
            let walk_newfid = match &req {
                Request::Walk { newfid, .. } => Some(*newfid),
                _ => None,
            };

            if proxy.receive(req.to_packet(tag).unwrap()).is_ok() {
                active_tags.push(tag);
            }
            pump_remote_sans_io(&mut proxy, t_remote, &mut downstream);

            while let Some((ofid, bytes)) = proxy.front() {
                let pkt = Packet::decode(bytes).unwrap();
                let rep = Reply::from_packet(&pkt).unwrap();
                let len = bytes.len();
                proxy.written(ofid, len).unwrap();
                active_tags.retain(|t| *t != pkt.tag);

                if pkt.tag == tag {
                    if is_write_attempt {
                        assert!(
                            matches!(rep, Reply::Error { .. }),
                            "read-only write unexpectedly succeeded: {rep:?}"
                        );
                    }
                    if let Reply::Walk { ref qids } = rep {
                        if is_walk_local_hello && qids.len() == 1 {
                            let prev = known_qids.insert(String::from("/hello"), qids[0].path);
                            if let Some(p) = prev {
                                assert_eq!(p, qids[0].path);
                            }
                        }
                        if is_walk_rem_hello && qids.len() == 2 {
                            let prev = known_qids.insert(String::from("/rem/hello"), qids[1].path);
                            if let Some(p) = prev {
                                assert_eq!(p, qids[1].path);
                            }
                        }
                        if let Some(nf) = walk_newfid
                            && !live_fids.contains(&nf)
                        {
                            live_fids.push(nf);
                        }
                    }
                }
            }

            if let (Some(&a), Some(&b)) = (known_qids.get("/hello"), known_qids.get("/rem/hello")) {
                assert_ne!(a, b, "Qid collision between /hello and /rem/hello");
            }
        }

        // Teardown must leave zero pending ops and zero panics.
        proxy.close(ServerCloseReason::PeerClosed);
        pump_remote_sans_io(&mut proxy, t_remote, &mut downstream);
        assert_eq!(proxy.backend().active_pending_ops(), 0);
        assert_eq!(proxy.backend().active_target_fids(), 0);
    }
}
