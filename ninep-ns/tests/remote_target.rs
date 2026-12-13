use std::collections::BTreeMap;

use ninep_client::AdmissionError;
use ninep_ns::remote::RemoteClientTarget;
use ninep_ns::remote::RemoteTargetConfig;
use ninep_ns::remote::RemoteTargetError;
use ninep_ns::remote::RemoteTargetState;
use ninep_ns::target::MountTarget;
use ninep_ns::target::TargetContext;
use ninep_ns::target::TargetFid;
use ninep_ns::target::TargetOpId;
use ninep_ns::target::TargetPoll;
use ninep_ns::target::TargetReply;
use ninep_ns::target::TargetRequest;
use ninep_ns::target::TargetStart;
use ninep_server::Backend;
use ninep_server::BackendEvent;
use ninep_server::BackendReply;
use ninep_server::CancelDisposition;
use ninep_server::Context;
use ninep_server::FidTable;
use ninep_server::HelloBackend;
use ninep_server::Limits as ServerLimits;
use ninep_server::RetireReason;
use ninep_server::ServerCore;
use ninep_wire::DMDIR;
use ninep_wire::NOFID;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;

fn default_ctx() -> TargetContext {
    TargetContext {
        msize: 65_536,
        read_capacity: 65_536 - 11,
    }
}

/// Pumps complete frames directly between a [`RemoteClientTarget`] and a [`ServerCore`]
/// without any OS or `std::io` transport (runs under `--no-default-features`).
fn pump_sans_io<B: Backend>(
    target: &mut RemoteClientTarget,
    server: &mut ServerCore<B>,
    rounds: usize,
) -> usize {
    let mut moved = 0usize;
    for _ in 0..rounds {
        let mut progressed = false;

        // Client -> Server
        while let Some((id, bytes)) = target.outbound_front() {
            let owned = bytes.to_vec();
            target.outbound_written(id, owned.len()).unwrap();
            let packet = Packet::decode(&owned).unwrap();
            server.receive(packet).unwrap();
            progressed = true;
            moved += 1;
        }

        // Poll server backend
        if server.poll_backend(64) > 0 {
            progressed = true;
            moved += 1;
        }

        // Server -> Client
        while let Some((id, bytes)) = server.front() {
            let owned = bytes.to_vec();
            server.written(id, owned.len()).unwrap();
            let packet = Packet::decode(&owned).unwrap();
            target.inbound_receive(packet).unwrap();
            progressed = true;
            moved += 1;
        }

        // Drive target completions & deferred clunks
        if target.drive(64) > 0 {
            progressed = true;
            moved += 1;
        }

        if !progressed {
            break;
        }
    }
    moved
}

/// Pumps only Client -> Server (without delivering Server -> Client replies).
fn pump_client_to_server<B: Backend>(
    target: &mut RemoteClientTarget,
    server: &mut ServerCore<B>,
) -> usize {
    let mut moved = 0;
    while let Some((id, bytes)) = target.outbound_front() {
        let owned = bytes.to_vec();
        target.outbound_written(id, owned.len()).unwrap();
        let packet = Packet::decode(&owned).unwrap();
        server.receive(packet).unwrap();
        moved += 1;
    }
    moved
}

/// Pumps only Server -> Client replies.
fn pump_server_to_client<B: Backend>(
    target: &mut RemoteClientTarget,
    server: &mut ServerCore<B>,
) -> usize {
    let mut moved = 0;
    while let Some((id, bytes)) = server.front() {
        let owned = bytes.to_vec();
        server.written(id, owned.len()).unwrap();
        let packet = Packet::decode(&owned).unwrap();
        target.inbound_receive(packet).unwrap();
        moved += 1;
    }
    moved
}

fn start_and_wait<B: Backend>(
    target: &mut RemoteClientTarget,
    server: &mut ServerCore<B>,
    request: TargetRequest,
) -> Result<TargetReply, String> {
    match target.start(default_ctx(), request) {
        TargetStart::Ready(res) => res,
        TargetStart::Pending(op) => wait_op(target, server, op),
    }
}

fn wait_op<B: Backend>(
    target: &mut RemoteClientTarget,
    server: &mut ServerCore<B>,
    op: TargetOpId,
) -> Result<TargetReply, String> {
    for _ in 0..64 {
        pump_sans_io(target, server, 8);
        match target.poll_op(op) {
            TargetPoll::Pending => {}
            TargetPoll::Ready(res) => return res,
            TargetPoll::CancelAcknowledged => {
                panic!("unexpected CancelAcknowledged while waiting for normal reply");
            }
        }
    }
    panic!("operation {op:?} did not complete in time");
}

// ============================================================================
// Controllable writable + async-pending test backend
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
enum TestNode {
    Root,
    Dir(String),
    File(String),
}

#[derive(Clone, Debug)]
struct FileEntry {
    qid_path: u64,
    mode: u32,
    data: Vec<u8>,
    unremovable: bool,
}

#[derive(Clone, Debug)]
enum PendingKind {
    BlockedRead {
        payload: Vec<u8>,
        cancelled: bool,
    },
    BlockedWalk {
        target_node: TestNode,
        qid: Qid,
        cancelled: bool,
    },
}

struct ControllableBackend {
    files: BTreeMap<String, FileEntry>,
    next_qid_path: u64,
    release_reads: bool,
    release_walks: bool,
    walk_cancel_finishes_original: bool,
    read_cancel_finishes_original: bool,
    delay_walk_names: Vec<String>,
    closed_fids: usize,
}

impl ControllableBackend {
    fn new() -> Self {
        let mut files = BTreeMap::new();
        files.insert(
            String::from("slow"),
            FileEntry {
                qid_path: 10,
                mode: 0o644,
                data: b"delayed payload".to_vec(),
                unremovable: false,
            },
        );
        files.insert(
            String::from("locked"),
            FileEntry {
                qid_path: 11,
                mode: 0o444,
                data: b"cannot delete".to_vec(),
                unremovable: true,
            },
        );
        files.insert(
            String::from("notes"),
            FileEntry {
                qid_path: 12,
                mode: 0o644,
                data: b"initial".to_vec(),
                unremovable: false,
            },
        );
        Self {
            files,
            next_qid_path: 100,
            release_reads: false,
            release_walks: false,
            walk_cancel_finishes_original: false,
            read_cancel_finishes_original: false,
            delay_walk_names: Vec::new(),
            closed_fids: 0,
        }
    }

    fn qid_for(&self, node: &TestNode) -> Qid {
        match node {
            TestNode::Root => Qid {
                kind: 0x80,
                version: 0,
                path: 0,
            },
            TestNode::Dir(_) => Qid {
                kind: 0x80,
                version: 0,
                path: 1,
            },
            TestNode::File(name) => {
                let path = self.files.get(name).map_or(999, |f| f.qid_path);
                Qid {
                    kind: 0,
                    version: 0,
                    path,
                }
            }
        }
    }

    fn stat_for(&self, node: &TestNode) -> Stat {
        match node {
            TestNode::Root => Stat {
                kind: 0,
                dev: 0,
                qid: self.qid_for(node),
                mode: DMDIR | 0o755,
                atime: 0,
                mtime: 0,
                length: 0,
                name: String::from("/"),
                uid: String::from("none"),
                gid: String::from("none"),
                muid: String::new(),
            },
            TestNode::Dir(name) => Stat {
                kind: 0,
                dev: 0,
                qid: self.qid_for(node),
                mode: DMDIR | 0o755,
                atime: 0,
                mtime: 0,
                length: 0,
                name: name.clone(),
                uid: String::from("none"),
                gid: String::from("none"),
                muid: String::new(),
            },
            TestNode::File(name) => {
                let entry = self.files.get(name);
                Stat {
                    kind: 0,
                    dev: 0,
                    qid: self.qid_for(node),
                    mode: entry.map_or(0o644, |f| f.mode),
                    atime: 0,
                    mtime: 0,
                    length: entry.map_or(0, |f| f.data.len() as u64),
                    name: name.clone(),
                    uid: String::from("none"),
                    gid: String::from("none"),
                    muid: String::new(),
                }
            }
        }
    }
}

impl Backend for ControllableBackend {
    type Fid = TestNode;
    type Pending = PendingKind;

    fn start(
        &mut self,
        context: Context,
        request: &Request,
        fids: &FidTable<Self::Fid>,
    ) -> ninep_server::Start<Self::Fid, Self::Pending> {
        match request {
            Request::Attach { afid, .. } => {
                if *afid != NOFID {
                    return ninep_server::Start::Ready(Err(String::from("no auth")));
                }
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Attach {
                        qid: self.qid_for(&TestNode::Root),
                    },
                    replacement: Some(TestNode::Root),
                }))
            }
            Request::Walk { fid, newfid, names } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let mut current = entry.value.clone();
                if names.len() == 1
                    && current == TestNode::Root
                    && self.delay_walk_names.contains(&names[0])
                    && self.files.contains_key(&names[0])
                {
                    let node = TestNode::File(names[0].clone());
                    let qid = self.qid_for(&node);
                    return ninep_server::Start::Pending(PendingKind::BlockedWalk {
                        target_node: node,
                        qid,
                        cancelled: false,
                    });
                }

                let mut qids = Vec::new();
                for name in names {
                    let next = match (&current, name.as_str()) {
                        (TestNode::Root, "sub") => Some(TestNode::Dir(String::from("sub"))),
                        (TestNode::Root, other) if self.files.contains_key(other) => {
                            Some(TestNode::File(String::from(other)))
                        }
                        (TestNode::Dir(_), "..") => Some(TestNode::Root),
                        _ => None,
                    };
                    let Some(next) = next else {
                        if qids.is_empty() {
                            return ninep_server::Start::Ready(Err(String::from("not found")));
                        }
                        break;
                    };
                    qids.push(self.qid_for(&next));
                    current = next;
                }
                let full = qids.len() == names.len();
                let replacement = if full && !(names.is_empty() && fid == newfid) {
                    Some(current)
                } else {
                    None
                };
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Walk { qids },
                    replacement,
                }))
            }
            Request::Open { fid, .. } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let node = entry.value.clone();
                let qid = self.qid_for(&node);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Open { qid, iounit: 4096 },
                    replacement: Some(node),
                }))
            }
            Request::Create {
                fid, name, perm, ..
            } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                if entry.value != TestNode::Root {
                    return ninep_server::Start::Ready(Err(String::from("not a directory")));
                }
                if self.files.contains_key(name) {
                    return ninep_server::Start::Ready(Err(String::from("file exists")));
                }
                let qid_path = self.next_qid_path;
                self.next_qid_path += 1;
                self.files.insert(
                    name.clone(),
                    FileEntry {
                        qid_path,
                        mode: *perm,
                        data: Vec::new(),
                        unremovable: false,
                    },
                );
                let node = TestNode::File(name.clone());
                let qid = self.qid_for(&node);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Create { qid, iounit: 4096 },
                    replacement: Some(node),
                }))
            }
            Request::Read { fid, offset, .. } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                match &entry.value {
                    TestNode::File(name) if name == "slow" => {
                        let data = self
                            .files
                            .get(name)
                            .map(|f| f.data.clone())
                            .unwrap_or_default();
                        let start = usize::try_from(*offset)
                            .unwrap_or(usize::MAX)
                            .min(data.len());
                        let take = (context.read_capacity as usize).min(data.len() - start);
                        let slice = data[start..start + take].to_vec();
                        ninep_server::Start::Pending(PendingKind::BlockedRead {
                            payload: slice,
                            cancelled: false,
                        })
                    }
                    TestNode::File(name) => {
                        let Some(file) = self.files.get(name) else {
                            return ninep_server::Start::Ready(Err(String::from("file removed")));
                        };
                        let start = usize::try_from(*offset)
                            .unwrap_or(usize::MAX)
                            .min(file.data.len());
                        let take = (context.read_capacity as usize).min(file.data.len() - start);
                        ninep_server::Start::Ready(Ok(BackendReply {
                            reply: Reply::Read {
                                data: file.data[start..start + take].to_vec(),
                            },
                            replacement: None,
                        }))
                    }
                    _ => ninep_server::Start::Ready(Ok(BackendReply {
                        reply: Reply::Read { data: Vec::new() },
                        replacement: None,
                    })),
                }
            }
            Request::Write { fid, offset, data } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let TestNode::File(name) = &entry.value else {
                    return ninep_server::Start::Ready(Err(String::from("cannot write directory")));
                };
                let Some(file) = self.files.get_mut(name) else {
                    return ninep_server::Start::Ready(Err(String::from("file removed")));
                };
                let off = usize::try_from(*offset).unwrap_or(usize::MAX);
                let end = off.saturating_add(data.len());
                if file.data.len() < end {
                    file.data.resize(end, 0);
                }
                file.data[off..end].copy_from_slice(data);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Write {
                        count: data.len() as u32,
                    },
                    replacement: None,
                }))
            }
            Request::Stat { fid } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let stat = self.stat_for(&entry.value);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Stat { stat },
                    replacement: None,
                }))
            }
            Request::Wstat { fid, stat } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let TestNode::File(name) = &entry.value else {
                    return ninep_server::Start::Ready(Err(String::from("cannot wstat directory")));
                };
                let Some(file) = self.files.get_mut(name) else {
                    return ninep_server::Start::Ready(Err(String::from("file removed")));
                };
                if stat.mode != u32::MAX {
                    file.mode = stat.mode;
                }
                if stat.length != u64::MAX {
                    file.data.resize(stat.length as usize, 0);
                }
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Wstat,
                    replacement: None,
                }))
            }
            Request::Remove { fid } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let TestNode::File(name) = &entry.value else {
                    return ninep_server::Start::Ready(Err(String::from(
                        "cannot remove directory",
                    )));
                };
                let Some(file) = self.files.get(name) else {
                    return ninep_server::Start::Ready(Err(String::from("file removed")));
                };
                if file.unremovable {
                    return ninep_server::Start::Ready(Err(String::from("permission denied")));
                }
                self.files.remove(name);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Remove,
                    replacement: None,
                }))
            }
            Request::Clunk { .. } => ninep_server::Start::Ready(Ok(BackendReply {
                reply: Reply::Clunk,
                replacement: None,
            })),
            Request::Auth { .. } | Request::Version { .. } | Request::Flush { .. } => {
                ninep_server::Start::Ready(Err(String::from("unsupported")))
            }
        }
    }

    fn poll(&mut self, _context: Context, pending: &mut Self::Pending) -> BackendEvent<Self::Fid> {
        match pending {
            PendingKind::BlockedRead { payload, cancelled } => {
                if *cancelled {
                    BackendEvent::CancelAcknowledged
                } else if self.release_reads {
                    BackendEvent::Reply(Ok(BackendReply {
                        reply: Reply::Read {
                            data: payload.clone(),
                        },
                        replacement: None,
                    }))
                } else {
                    BackendEvent::Pending
                }
            }
            PendingKind::BlockedWalk {
                target_node,
                qid,
                cancelled,
            } => {
                if *cancelled {
                    BackendEvent::CancelAcknowledged
                } else if self.release_walks {
                    BackendEvent::Reply(Ok(BackendReply {
                        reply: Reply::Walk {
                            qids: vec![qid.clone()],
                        },
                        replacement: Some(target_node.clone()),
                    }))
                } else {
                    BackendEvent::Pending
                }
            }
        }
    }

    fn cancel(&mut self, _context: Context, pending: &mut Self::Pending) -> CancelDisposition {
        match pending {
            PendingKind::BlockedRead { cancelled, .. } => {
                if self.read_cancel_finishes_original {
                    self.release_reads = true;
                    CancelDisposition::FinishOriginal
                } else {
                    *cancelled = true;
                    CancelDisposition::Pending
                }
            }
            PendingKind::BlockedWalk { cancelled, .. } => {
                if self.walk_cancel_finishes_original {
                    self.release_walks = true;
                    CancelDisposition::FinishOriginal
                } else {
                    *cancelled = true;
                    CancelDisposition::Pending
                }
            }
        }
    }

    fn hard_retire(&mut self, _pending: Self::Pending, _reason: RetireReason) {}

    fn close_fid(&mut self, _fid: Self::Fid) {
        self.closed_fids += 1;
    }
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn config_validation_rejects_invalid_bounds() {
    let mut cfg = RemoteTargetConfig::default();
    assert!(cfg.validate().is_ok());

    cfg.max_fids = 0;
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.max_fids = cfg.client_limits.fid_slots + 1;
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.max_pending_ops = 0;
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.max_pending_ops = cfg.client_limits.regular_slots + 1;
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.max_deferred_clunks = 0;
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.offered_msize = 64; // below MIN_FRAME (256)
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.uname = String::from("bad\0user");
    assert_eq!(
        RemoteClientTarget::new(cfg.clone()).err(),
        Some(RemoteTargetError::InvalidConfig)
    );

    cfg = RemoteTargetConfig::default();
    cfg.client_limits.control_slots = 0;
    assert_eq!(
        RemoteClientTarget::new(cfg).err(),
        Some(RemoteTargetError::Client(AdmissionError::InvalidLimits))
    );
}

#[test]
fn handshake_failures_mark_target_failed() {
    // 1. Version declined ("unknown").
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    assert_eq!(target.state(), RemoteTargetState::NegotiatingVersion);
    assert!(!target.is_ready());
    assert!(target.is_healthy());

    // Starting before ready fails cleanly without panic.
    let early = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("hello")],
        },
    );
    assert!(matches!(early, TargetStart::Ready(Err(_))));

    // Acknowledge outbound Tversion and feed declined Rversion.
    let (id, bytes) = target.outbound_front().unwrap();
    let len = bytes.len();
    target.outbound_written(id, len).unwrap();
    let declined = Reply::Version {
        msize: 65_536,
        version: String::from("unknown"),
    }
    .to_packet(ninep_wire::NOTAG)
    .unwrap();
    target.inbound_receive(declined).unwrap();
    assert_eq!(target.state(), RemoteTargetState::Failed);
    assert!(!target.is_healthy());
    assert!(!target.is_ready());
    assert!(target.failure_reason().is_some());

    // 2. Root Tattach rejected with Rerror.
    let cfg = RemoteTargetConfig {
        aname: String::from("/nonexistent_tree"),
        ..Default::default()
    };
    let mut target = RemoteClientTarget::new(cfg).unwrap();
    let mut server = ServerCore::new(HelloBackend, ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);
    assert_eq!(target.state(), RemoteTargetState::Failed);
    assert!(!target.is_healthy());
    assert!(
        target
            .failure_reason()
            .unwrap()
            .contains("unknown attach context")
    );
}

#[test]
fn sans_io_hello_backend_full_roundtrip() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(HelloBackend, ServerLimits::default()).unwrap();

    assert_eq!(target.state(), RemoteTargetState::NegotiatingVersion);
    assert!(target.outbound_front().is_some());

    pump_sans_io(&mut target, &mut server, 16);
    assert_eq!(target.state(), RemoteTargetState::Ready);
    assert!(target.is_ready());
    assert!(target.is_healthy());
    assert!(target.root_qid().is_some());
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(server.usage().fids, 1); // root fid 0 only

    // Walk to "hello".
    let hello_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("hello")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk {
            fid: Some(fid),
            qids,
        } => {
            assert_eq!(qids.len(), 1);
            fid
        }
        other => panic!("unexpected walk reply: {other:?}"),
    };
    assert_eq!(target.active_fids(), 1);

    // Stat "hello".
    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Stat { fid: hello_fid },
    )
    .unwrap()
    {
        TargetReply::Stat { stat } => {
            assert_eq!(stat.name, "hello");
            assert_eq!(stat.length, 12);
        }
        other => panic!("unexpected stat reply: {other:?}"),
    }

    // Open and read "hello".
    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open {
            fid: hello_fid,
            mode: 0,
        },
    )
    .unwrap()
    {
        TargetReply::Open { qid, .. } => assert_eq!(qid.path, 1),
        other => panic!("unexpected open reply: {other:?}"),
    }

    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Read {
            fid: hello_fid,
            offset: 0,
            count: 64,
        },
    )
    .unwrap()
    {
        TargetReply::Read { data } => assert_eq!(data, b"hello world\n"),
        other => panic!("unexpected read reply: {other:?}"),
    }

    // Clone root fid via empty Walk and stat root.
    let root_clone = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: Vec::new(),
        },
    )
    .unwrap()
    {
        TargetReply::Walk {
            fid: Some(fid),
            qids,
        } => {
            assert!(qids.is_empty());
            fid
        }
        other => panic!("unexpected clone walk reply: {other:?}"),
    };
    assert_eq!(target.active_fids(), 2);

    // Clunk both fids and verify zero leaked fids on both client and server.
    target.clunk(hello_fid);
    target.clunk(root_clone);
    pump_sans_io(&mut target, &mut server, 16);

    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(server.usage().fids, 1); // root fid 0 remains intact
}

#[test]
fn partial_and_failed_walks_release_wire_fids() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);
    assert!(target.is_ready());

    // Partial walk: ["sub", "missing"] -> 1 qid returned, fid = None.
    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("sub"), String::from("missing")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid, qids } => {
            assert_eq!(fid, None);
            assert_eq!(qids.len(), 1);
        }
        other => panic!("unexpected partial walk reply: {other:?}"),
    }
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(server.usage().fids, 1);

    // First-element walk error -> Rerror, wire fid released.
    let err = start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("does_not_exist")],
        },
    )
    .unwrap_err();
    assert!(err.contains("not found"));
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn create_write_wstat_remove_and_failed_remove_retire_fids() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);
    assert!(target.is_ready());

    // Clone root to create a new file.
    let dir_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: Vec::new(),
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };

    // Create "fresh.txt".
    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Create {
            fid: dir_fid,
            name: String::from("fresh.txt"),
            perm: 0o644,
            mode: 2,
        },
    )
    .unwrap()
    {
        TargetReply::Create { iounit, .. } => assert_eq!(iounit, 4096),
        other => panic!("unexpected create: {other:?}"),
    }

    // Write payload.
    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Write {
            fid: dir_fid,
            offset: 0,
            data: b"plan9 rules".to_vec(),
        },
    )
    .unwrap()
    {
        TargetReply::Write { count } => assert_eq!(count, 11),
        other => panic!("unexpected write: {other:?}"),
    }

    // Read back (testing iounit clamping: request > 4096 is clamped to 4096).
    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Read {
            fid: dir_fid,
            offset: 0,
            count: 16_384,
        },
    )
    .unwrap()
    {
        TargetReply::Read { data } => assert_eq!(data, b"plan9 rules"),
        other => panic!("unexpected read: {other:?}"),
    }

    // Wstat: truncate length to 5 bytes and change mode.
    let mut stat = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Stat { fid: dir_fid },
    )
    .unwrap()
    {
        TargetReply::Stat { stat } => stat,
        other => panic!("unexpected stat: {other:?}"),
    };
    stat.length = 5;
    stat.mode = 0o600;
    assert_eq!(
        start_and_wait(
            &mut target,
            &mut server,
            TargetRequest::Wstat { fid: dir_fid, stat }
        )
        .unwrap(),
        TargetReply::Wstat
    );

    match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Read {
            fid: dir_fid,
            offset: 0,
            count: 64,
        },
    )
    .unwrap()
    {
        TargetReply::Read { data } => assert_eq!(data, b"plan9"),
        other => panic!("unexpected read after wstat: {other:?}"),
    }

    // Remove "fresh.txt" -> succeeds and retires fid automatically.
    assert_eq!(
        start_and_wait(
            &mut target,
            &mut server,
            TargetRequest::Remove { fid: dir_fid }
        )
        .unwrap(),
        TargetReply::Remove
    );
    assert_eq!(target.active_fids(), 0);
    assert_eq!(server.usage().fids, 1);

    // Walk to "locked" and attempt Remove -> returns Rerror, MUST STILL retire wire fid!
    let locked_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("locked")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    assert_eq!(target.active_fids(), 1);

    let err = start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Remove { fid: locked_fid },
    )
    .unwrap_err();
    assert!(err.contains("permission denied"));
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn edge_case_8_disconnect_fault_isolation() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    let slow_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("slow")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open {
            fid: slow_fid,
            mode: 0,
        },
    )
    .unwrap();

    // Start blocked Read.
    let TargetStart::Pending(read_op) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: slow_fid,
            offset: 0,
            count: 64,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);
    assert_eq!(target.poll_op(read_op), TargetPoll::Pending);

    // Abruptly disconnect target while read is in flight.
    target.disconnect();
    assert!(!target.is_healthy());
    assert!(!target.is_ready());
    assert_eq!(target.state(), RemoteTargetState::Failed);
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.deferred_clunks(), 0);

    // In-flight op fails cleanly with an explicit error message.
    match target.poll_op(read_op) {
        TargetPoll::Ready(Err(msg)) => assert!(msg.contains("disconnected")),
        other => panic!("expected Ready(Err), got {other:?}"),
    }
    assert_eq!(target.pending_ops(), 0);

    // Subsequent starts fail cleanly without panicking.
    let after = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    );
    assert!(matches!(after, TargetStart::Ready(Err(_))));
}

#[test]
fn edge_case_9_tflush_cancellation_on_pending_read() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    let slow_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("slow")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open {
            fid: slow_fid,
            mode: 0,
        },
    )
    .unwrap();

    // Start blocked Read.
    let TargetStart::Pending(read_op) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: slow_fid,
            offset: 0,
            count: 64,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);
    assert_eq!(target.poll_op(read_op), TargetPoll::Pending);

    // Cancel via `Tflush`.
    assert_eq!(target.cancel_op(read_op), CancelDisposition::Pending);
    pump_sans_io(&mut target, &mut server, 16);
    assert_eq!(target.poll_op(read_op), TargetPoll::CancelAcknowledged);

    // Also test race where original reply wins before Rflush.
    server.backend_mut().read_cancel_finishes_original = true;
    let TargetStart::Pending(race_op) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: slow_fid,
            offset: 0,
            count: 64,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);
    assert_eq!(target.cancel_op(race_op), CancelDisposition::Pending);
    pump_sans_io(&mut target, &mut server, 16);
    match target.poll_op(race_op) {
        TargetPoll::Ready(Ok(TargetReply::Read { data })) => {
            assert_eq!(data, b"delayed payload");
        }
        other => panic!("expected original Read reply to win race, got {other:?}"),
    }

    target.clunk(slow_fid);
    pump_sans_io(&mut target, &mut server, 16);

    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn edge_case_12_deferred_downstream_clunk_on_busy_fid() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    // Subcase 1: deferred clunk unblocked when blocked read finishes normally.
    let fid1 = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("slow")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open { fid: fid1, mode: 0 },
    )
    .unwrap();

    let TargetStart::Pending(op1) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: fid1,
            offset: 0,
            count: 64,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);
    assert_eq!(target.poll_op(op1), TargetPoll::Pending);

    // Clunk while Read is still in flight -> `FidBusy` -> queued in `deferred_clunks`.
    target.clunk(fid1);
    assert_eq!(target.deferred_clunks(), 1);
    assert_eq!(target.active_fids(), 1);

    // Drive while read is still blocked -> clunk stays deferred without panicking.
    target.drive(16);
    assert_eq!(target.deferred_clunks(), 1);

    // Release read on backend and pump wire -> read finishes, deferred clunk auto-submits & settles.
    server.backend_mut().release_reads = true;
    pump_sans_io(&mut target, &mut server, 16);
    match target.poll_op(op1) {
        TargetPoll::Ready(Ok(TargetReply::Read { data })) => {
            assert_eq!(data, b"delayed payload");
        }
        other => panic!("expected finished read, got {other:?}"),
    }
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(server.usage().fids, 1);

    // Subcase 2: deferred clunk unblocked when blocked read is cancelled via Tflush.
    server.backend_mut().release_reads = false;
    let fid2 = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("slow")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open { fid: fid2, mode: 0 },
    )
    .unwrap();

    let TargetStart::Pending(op2) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: fid2,
            offset: 0,
            count: 64,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);

    target.clunk(fid2);
    assert_eq!(target.deferred_clunks(), 1);
    assert_eq!(target.active_fids(), 1);

    assert_eq!(target.cancel_op(op2), CancelDisposition::Pending);
    pump_sans_io(&mut target, &mut server, 16);
    assert_eq!(target.poll_op(op2), TargetPoll::CancelAcknowledged);

    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn hard_retire_in_flight_walk_cleans_up_new_fid_in_both_race_outcomes() {
    let mut backend = ControllableBackend::new();
    backend.delay_walk_names.push(String::from("notes"));
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(backend, ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    // Outcome A: `Rwalk` wins the race after `hard_retire_op`!
    // Server establishes `newfid`, and `RemoteClientTarget` MUST automatically `Tclunk` it.
    server.backend_mut().walk_cancel_finishes_original = true;
    let TargetStart::Pending(walk_op_a) = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    ) else {
        panic!("expected pending walk");
    };
    pump_client_to_server(&mut target, &mut server);
    assert_eq!(target.active_fids(), 1);

    target.hard_retire_op(walk_op_a, RetireReason::Reset);
    pump_sans_io(&mut target, &mut server, 16);

    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(server.usage().fids, 1);

    // Outcome B: `Tflush` cancels the walk before `Rwalk` is produced.
    server.backend_mut().walk_cancel_finishes_original = false;
    server.backend_mut().release_walks = false;
    let TargetStart::Pending(walk_op_b) = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    ) else {
        panic!("expected pending walk");
    };
    pump_client_to_server(&mut target, &mut server);
    assert_eq!(target.active_fids(), 1);

    target.hard_retire_op(walk_op_b, RetireReason::Reset);
    pump_sans_io(&mut target, &mut server, 16);

    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(server.usage().fids, 1);

    // Outcome C: `Rwalk` already arrived in `target` (ready to be polled) when `hard_retire_op` runs.
    server.backend_mut().release_walks = true;
    let TargetStart::Pending(walk_op_c) = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    ) else {
        panic!("expected pending walk");
    };
    pump_client_to_server(&mut target, &mut server);
    server.poll_backend(16);
    pump_server_to_client(&mut target, &mut server);
    assert_eq!(target.active_fids(), 1);

    // Hard-retire before caller ever calls `poll_op`!
    target.hard_retire_op(walk_op_c, RetireReason::Reset);
    pump_sans_io(&mut target, &mut server, 16);

    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn retire_all_cleans_up_active_ops_and_fids_keeping_root_healthy() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    // Open two fids: one idle ("notes"), one with an in-flight blocked read ("slow").
    let notes_fid: TargetFid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    let slow_fid: TargetFid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("slow")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open {
            fid: slow_fid,
            mode: 0,
        },
    )
    .unwrap();
    let TargetStart::Pending(_) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: slow_fid,
            offset: 0,
            count: 32,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);
    assert_eq!(target.active_fids(), 2);
    assert!(notes_fid != slow_fid);

    // Retire all: hard-retires the blocked read, clunks idle fid immediately, defers busy fid.
    target.retire_all(RetireReason::Reset);
    pump_sans_io(&mut target, &mut server, 24);

    assert!(target.is_ready());
    assert!(target.is_healthy());
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(target.pending_ops(), 0);
    assert_eq!(server.usage().fids, 1);

    // Target remains usable after retire_all!
    let fresh_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk after retire_all: {other:?}"),
    };
    target.clunk(fresh_fid);
    pump_sans_io(&mut target, &mut server, 16);
    assert_eq!(target.active_fids(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn wire_fid_never_reused_before_rclunk_and_capacity_bounds_enforced() {
    let mut cfg = RemoteTargetConfig::default();
    cfg.client_limits.fid_slots = 3; // 1 root + 2 user fids
    cfg.max_fids = 2;
    cfg.max_pending_ops = 2;

    let mut target = RemoteClientTarget::new(cfg).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);
    assert!(target.is_ready());

    // Allocate both wire fids (1 and 2).
    let fid1 = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk 1: {other:?}"),
    };
    let fid2 = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk 2: {other:?}"),
    };
    assert_eq!(target.active_fids(), 2);

    // 3rd walk is rejected cleanly due to bounded `max_fids`.
    let exhausted = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    );
    assert!(matches!(exhausted, TargetStart::Ready(Err(ref m)) if m.contains("fid capacity")));

    // Clunk `fid1`, send `Tclunk` to server, but DO NOT deliver `Rclunk` back yet!
    target.clunk(fid1);
    pump_client_to_server(&mut target, &mut server);
    // Wire fid 1 is still in-flight (`Rclunk` not settled), so it MUST NOT be reused yet!
    assert_eq!(target.active_fids(), 2);
    let still_exhausted = target.start(
        default_ctx(),
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    );
    assert!(matches!(still_exhausted, TargetStart::Ready(Err(_))));

    // Now deliver `Rclunk` -> wire fid 1 returns to free pool and can be reused!
    pump_server_to_client(&mut target, &mut server);
    assert_eq!(target.active_fids(), 1);

    let fid3 = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("notes")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk 3: {other:?}"),
    };
    assert_ne!(fid3, fid1);
    assert_ne!(fid3, fid2);
    assert_eq!(target.active_fids(), 2);

    target.clunk(fid2);
    target.clunk(fid3);
    pump_sans_io(&mut target, &mut server, 16);
    assert_eq!(target.active_fids(), 0);
    assert_eq!(server.usage().fids, 1);
}

#[test]
fn protocol_error_on_unsolicited_packet_fails_target_cleanly() {
    let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    let slow_fid = match start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Walk {
            base: None,
            names: vec![String::from("slow")],
        },
    )
    .unwrap()
    {
        TargetReply::Walk { fid: Some(f), .. } => f,
        other => panic!("unexpected walk: {other:?}"),
    };
    start_and_wait(
        &mut target,
        &mut server,
        TargetRequest::Open {
            fid: slow_fid,
            mode: 0,
        },
    )
    .unwrap();

    let TargetStart::Pending(read_op) = target.start(
        default_ctx(),
        TargetRequest::Read {
            fid: slow_fid,
            offset: 0,
            count: 32,
        },
    ) else {
        panic!("expected pending read");
    };
    pump_sans_io(&mut target, &mut server, 4);

    // Inject an unsolicited packet for an unused tag (protocol violation).
    let bogus = Reply::Clunk.to_packet(4242).unwrap();
    let err = target.inbound_receive(bogus).unwrap_err();
    assert!(err.contains("protocol error"));
    assert!(!target.is_healthy());
    assert_eq!(target.state(), RemoteTargetState::Failed);

    // In-flight op fails cleanly with an explicit error string.
    assert!(matches!(target.poll_op(read_op), TargetPoll::Ready(Err(_))));
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.pending_ops(), 0);
}

#[test]
fn deferred_clunk_overflow_fails_closed_without_panic() {
    let cfg = RemoteTargetConfig {
        max_deferred_clunks: 1,
        ..Default::default()
    };
    let mut target = RemoteClientTarget::new(cfg).unwrap();
    let mut server = ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();
    pump_sans_io(&mut target, &mut server, 16);

    // Open two fids to "slow" and start blocked reads on both.
    let mut fids = Vec::new();
    let mut ops = Vec::new();
    for _ in 0..2 {
        let fid = match start_and_wait(
            &mut target,
            &mut server,
            TargetRequest::Walk {
                base: None,
                names: vec![String::from("slow")],
            },
        )
        .unwrap()
        {
            TargetReply::Walk { fid: Some(f), .. } => f,
            other => panic!("unexpected walk: {other:?}"),
        };
        start_and_wait(
            &mut target,
            &mut server,
            TargetRequest::Open { fid, mode: 0 },
        )
        .unwrap();
        let TargetStart::Pending(op) = target.start(
            default_ctx(),
            TargetRequest::Read {
                fid,
                offset: 0,
                count: 16,
            },
        ) else {
            panic!("expected pending read");
        };
        fids.push(fid);
        ops.push(op);
    }
    pump_sans_io(&mut target, &mut server, 4);

    // First clunk occupies the single deferred clunk slot.
    target.clunk(fids[0]);
    assert!(target.is_healthy());
    assert_eq!(target.deferred_clunks(), 1);

    // Second clunk exceeds `max_deferred_clunks` -> fails closed cleanly without panic.
    target.clunk(fids[1]);
    assert!(!target.is_healthy());
    assert_eq!(target.state(), RemoteTargetState::Failed);
    for op in ops {
        assert!(matches!(target.poll_op(op), TargetPoll::Ready(Err(_))));
    }
    assert_eq!(target.active_fids(), 0);
    assert_eq!(target.deferred_clunks(), 0);
    assert_eq!(target.pending_ops(), 0);
}

#[cfg(feature = "std")]
mod std_memory_io_tests {
    use super::*;
    use ninep_transport::FrameDecoder;
    use ninep_transport::MemoryIo;
    use std::io::Read;
    use std::io::Write;

    fn pump_server_io<B: Backend>(
        server: &mut ServerCore<B>,
        io: &mut MemoryIo,
        decoder: &mut FrameDecoder,
        budget: usize,
    ) -> usize {
        let mut work = 0;
        let mut buf = [0u8; 256];

        // Read from client into server
        while work < budget {
            match io.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let mut off = 0;
                    while off < n {
                        let feed = decoder.feed(&buf[off..n]).unwrap();
                        off += feed.consumed;
                        if let Some(pkt) = feed.packet {
                            server.receive(pkt).unwrap();
                            work += 1;
                        } else if feed.consumed == 0 {
                            break;
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("server read error: {e}"),
            }
        }

        work += server.poll_backend(budget);

        // Write server replies back to client
        while work < budget {
            let Some((id, slice)) = server.front() else {
                break;
            };
            match io.write(slice) {
                Ok(n) => {
                    server.written(id, n).unwrap();
                    work += 1;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("server write error: {e}"),
            }
        }
        work
    }

    fn pump_both_io<B: Backend>(
        target: &mut RemoteClientTarget,
        client_io: &mut MemoryIo,
        client_dec: &mut FrameDecoder,
        server: &mut ServerCore<B>,
        server_io: &mut MemoryIo,
        server_dec: &mut FrameDecoder,
    ) {
        for _ in 0..256 {
            let cw = target.pump_io(client_io, client_dec, 32).unwrap();
            let sw = pump_server_io(server, server_io, server_dec, 32);
            if cw == 0 && sw == 0 {
                break;
            }
        }
    }

    #[test]
    fn memory_io_tiny_ring_backpressure_roundtrip() {
        // 64-byte ring forces multi-chunk writes and reads on almost every frame!
        let (mut client_io, mut server_io) = MemoryIo::pair(64).unwrap();
        let mut client_dec = FrameDecoder::new(65_536).unwrap();
        let mut server_dec = FrameDecoder::new(65_536).unwrap();

        let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
        let mut server = ServerCore::new(HelloBackend, ServerLimits::default()).unwrap();

        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        assert!(target.is_ready());
        assert!(target.is_healthy());
        assert!(target.root_qid().is_some());

        // Walk -> Open -> Read -> Stat -> Clunk over the 64-byte ring.
        let TargetStart::Pending(walk_op) = target.start(
            default_ctx(),
            TargetRequest::Walk {
                base: None,
                names: vec![String::from("hello")],
            },
        ) else {
            panic!("expected pending walk");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        let fid = match target.poll_op(walk_op) {
            TargetPoll::Ready(Ok(TargetReply::Walk { fid: Some(f), qids })) => {
                assert_eq!(qids.len(), 1);
                f
            }
            other => panic!("unexpected walk poll: {other:?}"),
        };

        let TargetStart::Pending(stat_op) =
            target.start(default_ctx(), TargetRequest::Stat { fid })
        else {
            panic!("expected pending stat");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        match target.poll_op(stat_op) {
            TargetPoll::Ready(Ok(TargetReply::Stat { stat })) => {
                assert_eq!(stat.name, "hello");
                assert_eq!(stat.length, 12);
            }
            other => panic!("unexpected stat poll: {other:?}"),
        }

        let TargetStart::Pending(open_op) =
            target.start(default_ctx(), TargetRequest::Open { fid, mode: 0 })
        else {
            panic!("expected pending open");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        assert!(matches!(
            target.poll_op(open_op),
            TargetPoll::Ready(Ok(TargetReply::Open { .. }))
        ));

        let TargetStart::Pending(read_op) = target.start(
            default_ctx(),
            TargetRequest::Read {
                fid,
                offset: 0,
                count: 64,
            },
        ) else {
            panic!("expected pending read");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        match target.poll_op(read_op) {
            TargetPoll::Ready(Ok(TargetReply::Read { data })) => {
                assert_eq!(data, b"hello world\n");
            }
            other => panic!("unexpected read poll: {other:?}"),
        }

        target.clunk(fid);
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );

        assert_eq!(target.active_fids(), 0);
        assert_eq!(target.deferred_clunks(), 0);
        assert_eq!(target.pending_ops(), 0);
        assert_eq!(server.usage().fids, 1);
    }

    #[test]
    fn memory_io_peer_drop_fails_inflight_op_and_marks_unhealthy() {
        let (mut client_io, mut server_io) = MemoryIo::pair(64).unwrap();
        let mut client_dec = FrameDecoder::new(65_536).unwrap();
        let mut server_dec = FrameDecoder::new(65_536).unwrap();

        let mut target = RemoteClientTarget::new(RemoteTargetConfig::default()).unwrap();
        let mut server =
            ServerCore::new(ControllableBackend::new(), ServerLimits::default()).unwrap();

        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        assert!(target.is_ready());

        // Walk and open "slow".
        let TargetStart::Pending(walk_op) = target.start(
            default_ctx(),
            TargetRequest::Walk {
                base: None,
                names: vec![String::from("slow")],
            },
        ) else {
            panic!("expected pending walk");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        let fid = match target.poll_op(walk_op) {
            TargetPoll::Ready(Ok(TargetReply::Walk { fid: Some(f), .. })) => f,
            other => panic!("unexpected walk: {other:?}"),
        };
        let TargetStart::Pending(open_op) =
            target.start(default_ctx(), TargetRequest::Open { fid, mode: 0 })
        else {
            panic!("expected pending open");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        assert!(matches!(
            target.poll_op(open_op),
            TargetPoll::Ready(Ok(TargetReply::Open { .. }))
        ));

        // Start blocked Read, pump request to server.
        let TargetStart::Pending(read_op) = target.start(
            default_ctx(),
            TargetRequest::Read {
                fid,
                offset: 0,
                count: 64,
            },
        ) else {
            panic!("expected pending read");
        };
        pump_both_io(
            &mut target,
            &mut client_io,
            &mut client_dec,
            &mut server,
            &mut server_io,
            &mut server_dec,
        );
        assert_eq!(target.poll_op(read_op), TargetPoll::Pending);

        // Drop peer `MemoryIo` -> client sees EOF / BrokenPipe on next `pump_io`.
        drop(server_io);
        let err = target
            .pump_io(&mut client_io, &mut client_dec, 32)
            .unwrap_err();
        assert!(!err.is_empty());
        assert!(!target.is_healthy());
        assert_eq!(target.state(), RemoteTargetState::Failed);

        match target.poll_op(read_op) {
            TargetPoll::Ready(Err(msg)) => assert!(!msg.is_empty()),
            other => panic!("expected Ready(Err) after peer drop, got {other:?}"),
        }
        assert_eq!(target.active_fids(), 0);
        assert_eq!(target.pending_ops(), 0);
    }
}
