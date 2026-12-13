use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use ninep_ns::backend::NamespaceBackend;
use ninep_ns::backend::NamespaceBackendError;
use ninep_ns::backend::NamespaceBackendLimits;
use ninep_ns::local::LocalBackendTarget;
use ninep_ns::local::LocalTargetError;
use ninep_ns::local::LocalTargetLimits;
use ninep_ns::mount::MountFlags;
use ninep_ns::mount::MountMode;
use ninep_ns::mount::Namespace;
use ninep_ns::mount::NamespaceLimits;
use ninep_ns::mount::TargetId;
use ninep_ns::target::MountTarget;
use ninep_ns::union::UnionLimits;
use ninep_ns::union::decode_stat_stream;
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
use ninep_server::Status;
use ninep_wire::DMDIR;
use ninep_wire::NOFID;
use ninep_wire::NOTAG;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;

// ---------------------------------------------------------------------------
// Test harness driving ServerCore<NamespaceBackend> directly over wire Packets
// ---------------------------------------------------------------------------

struct ClientHarness {
    server: ServerCore<NamespaceBackend>,
    next_tag: u16,
}

impl ClientHarness {
    fn new(backend: NamespaceBackend) -> Self {
        let server = ServerCore::new(backend, ServerLimits::default()).expect("server core");
        let mut h = Self {
            server,
            next_tag: 1,
        };
        h.version(8192);
        h
    }

    fn version(&mut self, msize: u32) {
        let req = Request::Version {
            msize,
            version: String::from("9P2000"),
        };
        let pkt = req.to_packet(NOTAG).expect("encode Tversion");
        self.server.receive(pkt).expect("receive Tversion");
        let (tag, reply) = self.drain_one_reply();
        assert_eq!(tag, NOTAG);
        assert!(matches!(reply, Reply::Version { .. }));
        assert_eq!(self.server.status(), Status::Ready);
    }

    fn alloc_tag(&mut self) -> u16 {
        let tag = self.next_tag;
        self.next_tag = if tag >= 60_000 { 1 } else { tag + 1 };
        tag
    }

    fn send(&mut self, request: Request) -> u16 {
        let tag = self.alloc_tag();
        let pkt = request.to_packet(tag).expect("encode request");
        self.server.receive(pkt).expect("receive request");
        tag
    }

    fn drain_one_reply(&mut self) -> (u16, Reply) {
        let (id, bytes) = self.server.front().expect("expected queued reply");
        let owned = bytes.to_vec();
        self.server.written(id, owned.len()).expect("mark written");
        let pkt = Packet::decode(&owned).expect("decode reply packet");
        let reply = Reply::from_packet(&pkt).expect("parse reply");
        (pkt.tag, reply)
    }

    fn drain_all_replies(&mut self) -> Vec<(u16, Reply)> {
        let mut out = Vec::new();
        while self.server.front().is_some() {
            out.push(self.drain_one_reply());
        }
        out
    }

    fn call(&mut self, request: Request) -> Reply {
        let tag = self.send(request);
        let (rtag, reply) = self.drain_one_reply();
        assert_eq!(rtag, tag);
        reply
    }

    fn attach(&mut self, fid: u32, aname: &str) -> Qid {
        match self.call(Request::Attach {
            fid,
            afid: NOFID,
            uname: String::from("glenda"),
            aname: String::from(aname),
        }) {
            Reply::Attach { qid } => qid,
            other => panic!("expected Rattach, got {other:?}"),
        }
    }

    fn walk(&mut self, fid: u32, newfid: u32, names: &[&str]) -> Vec<Qid> {
        match self.call(Request::Walk {
            fid,
            newfid,
            names: names.iter().map(|s| String::from(*s)).collect(),
        }) {
            Reply::Walk { qids } => qids,
            other => panic!("expected Rwalk, got {other:?}"),
        }
    }

    fn open(&mut self, fid: u32, mode: u8) -> Qid {
        match self.call(Request::Open { fid, mode }) {
            Reply::Open { qid, .. } => qid,
            other => panic!("expected Ropen, got {other:?}"),
        }
    }

    fn create(&mut self, fid: u32, name: &str, perm: u32, mode: u8) -> Qid {
        match self.call(Request::Create {
            fid,
            name: String::from(name),
            perm,
            mode,
        }) {
            Reply::Create { qid, .. } => qid,
            other => panic!("expected Rcreate, got {other:?}"),
        }
    }

    fn read(&mut self, fid: u32, offset: u64, count: u32) -> Vec<u8> {
        match self.call(Request::Read { fid, offset, count }) {
            Reply::Read { data } => data,
            other => panic!("expected Rread, got {other:?}"),
        }
    }

    fn write(&mut self, fid: u32, offset: u64, data: &[u8]) -> u32 {
        match self.call(Request::Write {
            fid,
            offset,
            data: data.to_vec(),
        }) {
            Reply::Write { count } => count,
            other => panic!("expected Rwrite, got {other:?}"),
        }
    }

    fn stat(&mut self, fid: u32) -> Stat {
        match self.call(Request::Stat { fid }) {
            Reply::Stat { stat } => stat,
            other => panic!("expected Rstat, got {other:?}"),
        }
    }

    fn clunk(&mut self, fid: u32) {
        match self.call(Request::Clunk { fid }) {
            Reply::Clunk => {}
            other => panic!("expected Rclunk, got {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Deterministic in-memory 9P2000 Backend for testing full read/write/create/
// remove/wstat/subdirs/pending/cancel flows
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum MemNode {
    Dir {
        qid_path: u64,
        mode: u32,
        children: BTreeMap<String, u64>,
    },
    File {
        qid_path: u64,
        mode: u32,
        data: Vec<u8>,
    },
}

struct MemFs {
    nodes: BTreeMap<u64, MemNode>,
    parents: BTreeMap<u64, u64>,
    names: BTreeMap<u64, String>,
    next_qid: u64,
    live_fids: Arc<AtomicUsize>,
    block_reads: Arc<AtomicBool>,
    release_reads: Arc<AtomicBool>,
    cancel_async: bool,
    pending_canceled: Arc<AtomicUsize>,
}

#[derive(Clone, Debug)]
struct MemFid {
    node_id: u64,
}

struct MemPendingRead {
    node_id: u64,
    offset: u64,
    count: usize,
    cancel_requested: bool,
}

impl MemFs {
    fn new() -> Self {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            1,
            MemNode::Dir {
                qid_path: 1,
                mode: DMDIR | 0o755,
                children: BTreeMap::new(),
            },
        );
        let mut parents = BTreeMap::new();
        parents.insert(1, 1);
        let mut names = BTreeMap::new();
        names.insert(1, String::from("/"));
        Self {
            nodes,
            parents,
            names,
            next_qid: 2,
            live_fids: Arc::new(AtomicUsize::new(0)),
            block_reads: Arc::new(AtomicBool::new(false)),
            release_reads: Arc::new(AtomicBool::new(false)),
            cancel_async: false,
            pending_canceled: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn add_dir(&mut self, parent: u64, name: &str) -> u64 {
        let id = self.next_qid;
        self.next_qid += 1;
        self.nodes.insert(
            id,
            MemNode::Dir {
                qid_path: id,
                mode: DMDIR | 0o755,
                children: BTreeMap::new(),
            },
        );
        self.parents.insert(id, parent);
        self.names.insert(id, String::from(name));
        if let Some(MemNode::Dir { children, .. }) = self.nodes.get_mut(&parent) {
            children.insert(String::from(name), id);
        }
        id
    }

    fn add_file(&mut self, parent: u64, name: &str, content: &[u8]) -> u64 {
        let id = self.next_qid;
        self.next_qid += 1;
        self.nodes.insert(
            id,
            MemNode::File {
                qid_path: id,
                mode: 0o644,
                data: content.to_vec(),
            },
        );
        self.parents.insert(id, parent);
        self.names.insert(id, String::from(name));
        if let Some(MemNode::Dir { children, .. }) = self.nodes.get_mut(&parent) {
            children.insert(String::from(name), id);
        }
        id
    }

    fn qid_of(&self, id: u64) -> Option<Qid> {
        match self.nodes.get(&id)? {
            MemNode::Dir { qid_path, .. } => Some(Qid {
                kind: 0x80,
                version: 0,
                path: *qid_path,
            }),
            MemNode::File { qid_path, .. } => Some(Qid {
                kind: 0,
                version: 0,
                path: *qid_path,
            }),
        }
    }

    fn stat_of(&self, id: u64) -> Option<Stat> {
        let name = self.names.get(&id)?.clone();
        match self.nodes.get(&id)? {
            MemNode::Dir { qid_path, mode, .. } => Some(Stat {
                kind: 0,
                dev: 0,
                qid: Qid {
                    kind: 0x80,
                    version: 0,
                    path: *qid_path,
                },
                mode: *mode,
                atime: 0,
                mtime: 0,
                length: 0,
                name,
                uid: String::from("glenda"),
                gid: String::from("glenda"),
                muid: String::from("glenda"),
            }),
            MemNode::File {
                qid_path,
                mode,
                data,
            } => Some(Stat {
                kind: 0,
                dev: 0,
                qid: Qid {
                    kind: 0,
                    version: 0,
                    path: *qid_path,
                },
                mode: *mode,
                atime: 0,
                mtime: 0,
                length: data.len() as u64,
                name,
                uid: String::from("glenda"),
                gid: String::from("glenda"),
                muid: String::from("glenda"),
            }),
        }
    }

    fn encode_dir(&self, id: u64) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(MemNode::Dir { children, .. }) = self.nodes.get(&id) {
            for &child_id in children.values() {
                if let Some(stat) = self.stat_of(child_id) {
                    out.extend_from_slice(&stat.encode().expect("encode child stat"));
                }
            }
        }
        out
    }

    fn new_fid(&self, node_id: u64) -> MemFid {
        self.live_fids.fetch_add(1, Ordering::SeqCst);
        MemFid { node_id }
    }
}

impl Backend for MemFs {
    type Fid = MemFid;
    type Pending = MemPendingRead;

    fn start(
        &mut self,
        context: Context,
        request: &Request,
        fids: &FidTable<Self::Fid>,
    ) -> ninep_server::Start<Self::Fid, Self::Pending> {
        match request {
            Request::Auth { .. } => {
                ninep_server::Start::Ready(Err(String::from("authentication not required")))
            }
            Request::Attach { .. } => {
                let qid = self.qid_of(1).expect("root");
                let fid = self.new_fid(1);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Attach { qid },
                    replacement: Some(fid),
                }))
            }
            Request::Walk { fid, newfid, names } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let mut cur = entry.value.node_id;
                let mut qids = Vec::new();
                for name in names {
                    let next = if name == ".." {
                        self.parents.get(&cur).copied()
                    } else if let Some(MemNode::Dir { children, .. }) = self.nodes.get(&cur) {
                        children.get(name).copied()
                    } else {
                        None
                    };
                    let Some(next_id) = next else {
                        if qids.is_empty() {
                            return ninep_server::Start::Ready(Err(String::from(
                                "file does not exist",
                            )));
                        }
                        break;
                    };
                    cur = next_id;
                    qids.push(self.qid_of(cur).expect("node qid"));
                }
                let full = qids.len() == names.len();
                let replacement = if full && !(names.is_empty() && fid == newfid) {
                    Some(self.new_fid(cur))
                } else {
                    None
                };
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Walk { qids },
                    replacement,
                }))
            }
            Request::Open { fid, mode } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let node_id = entry.value.node_id;
                if (*mode & 0x10) != 0
                    && let Some(MemNode::File { data, .. }) = self.nodes.get_mut(&node_id)
                {
                    data.clear();
                }
                let Some(qid) = self.qid_of(node_id) else {
                    return ninep_server::Start::Ready(Err(String::from("deleted")));
                };
                let new_fid = self.new_fid(node_id);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Open { qid, iounit: 0 },
                    replacement: Some(new_fid),
                }))
            }
            Request::Create {
                fid,
                name,
                perm,
                mode: _,
            } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let parent = entry.value.node_id;
                let exists = match self.nodes.get(&parent) {
                    Some(MemNode::Dir { children, .. }) => children.contains_key(name),
                    _ => return ninep_server::Start::Ready(Err(String::from("not a directory"))),
                };
                if exists {
                    return ninep_server::Start::Ready(Err(String::from("file already exists")));
                }
                let child_id = if (*perm & DMDIR) != 0 {
                    self.add_dir(parent, name)
                } else {
                    self.add_file(parent, name, &[])
                };
                let qid = self.qid_of(child_id).expect("child qid");
                let new_fid = self.new_fid(child_id);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Create { qid, iounit: 0 },
                    replacement: Some(new_fid),
                }))
            }
            Request::Read { fid, offset, .. } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let node_id = entry.value.node_id;
                let count = context.read_capacity as usize;
                if self.block_reads.load(Ordering::SeqCst)
                    && matches!(self.nodes.get(&node_id), Some(MemNode::File { .. }))
                {
                    return ninep_server::Start::Pending(MemPendingRead {
                        node_id,
                        offset: *offset,
                        count,
                        cancel_requested: false,
                    });
                }
                match self.nodes.get(&node_id) {
                    Some(MemNode::Dir { .. }) => {
                        let encoded = self.encode_dir(node_id);
                        let start = (*offset as usize).min(encoded.len());
                        if start == encoded.len() {
                            return ninep_server::Start::Ready(Ok(BackendReply {
                                reply: Reply::Read { data: Vec::new() },
                                replacement: None,
                            }));
                        }
                        // Return whole Stat records that fit within `count`.
                        let mut end = start;
                        let mut rest = &encoded[start..];
                        while rest.len() >= 2 {
                            let inner = u16::from_le_bytes([rest[0], rest[1]]) as usize;
                            let rec_len = inner + 2;
                            if (end - start) + rec_len > count {
                                break;
                            }
                            end += rec_len;
                            rest = &rest[rec_len..];
                        }
                        ninep_server::Start::Ready(Ok(BackendReply {
                            reply: Reply::Read {
                                data: encoded[start..end].to_vec(),
                            },
                            replacement: None,
                        }))
                    }
                    Some(MemNode::File { data, .. }) => {
                        let start = (*offset as usize).min(data.len());
                        let end = (start + count).min(data.len());
                        ninep_server::Start::Ready(Ok(BackendReply {
                            reply: Reply::Read {
                                data: data[start..end].to_vec(),
                            },
                            replacement: None,
                        }))
                    }
                    None => ninep_server::Start::Ready(Err(String::from("deleted"))),
                }
            }
            Request::Write { fid, offset, data } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let node_id = entry.value.node_id;
                let Some(MemNode::File { data: buf, .. }) = self.nodes.get_mut(&node_id) else {
                    return ninep_server::Start::Ready(Err(String::from("not a writable file")));
                };
                let start = *offset as usize;
                let end = start + data.len();
                if buf.len() < end {
                    buf.resize(end, 0);
                }
                buf[start..end].copy_from_slice(data);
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
                match self.stat_of(entry.value.node_id) {
                    Some(stat) => ninep_server::Start::Ready(Ok(BackendReply {
                        reply: Reply::Stat { stat },
                        replacement: None,
                    })),
                    None => ninep_server::Start::Ready(Err(String::from("deleted"))),
                }
            }
            Request::Wstat { fid, stat } => {
                let Some(entry) = fids.get(*fid) else {
                    return ninep_server::Start::Ready(Err(String::from("unknown fid")));
                };
                let node_id = entry.value.node_id;
                if stat.mode != u32::MAX {
                    match self.nodes.get_mut(&node_id) {
                        Some(MemNode::File { mode, .. }) | Some(MemNode::Dir { mode, .. }) => {
                            *mode = stat.mode;
                        }
                        None => return ninep_server::Start::Ready(Err(String::from("deleted"))),
                    }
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
                let node_id = entry.value.node_id;
                if node_id == 1 {
                    return ninep_server::Start::Ready(Err(String::from("cannot remove root")));
                }
                if let Some(&parent) = self.parents.get(&node_id)
                    && let Some(name) = self.names.get(&node_id).cloned()
                    && let Some(MemNode::Dir { children, .. }) = self.nodes.get_mut(&parent)
                {
                    children.remove(&name);
                }
                self.nodes.remove(&node_id);
                ninep_server::Start::Ready(Ok(BackendReply {
                    reply: Reply::Remove,
                    replacement: None,
                }))
            }
            Request::Clunk { .. } => ninep_server::Start::Ready(Ok(BackendReply {
                reply: Reply::Clunk,
                replacement: None,
            })),
            Request::Version { .. } | Request::Flush { .. } => {
                ninep_server::Start::Ready(Err(String::from("core-managed request")))
            }
        }
    }

    fn poll(&mut self, _context: Context, pending: &mut Self::Pending) -> BackendEvent<Self::Fid> {
        if pending.cancel_requested {
            self.pending_canceled.fetch_add(1, Ordering::SeqCst);
            return BackendEvent::CancelAcknowledged;
        }
        if !self.release_reads.load(Ordering::SeqCst) {
            return BackendEvent::Pending;
        }
        match self.nodes.get(&pending.node_id) {
            Some(MemNode::File { data, .. }) => {
                let start = (pending.offset as usize).min(data.len());
                let end = (start + pending.count).min(data.len());
                BackendEvent::Reply(Ok(BackendReply {
                    reply: Reply::Read {
                        data: data[start..end].to_vec(),
                    },
                    replacement: None,
                }))
            }
            _ => BackendEvent::Reply(Err(String::from("deleted"))),
        }
    }

    fn cancel(&mut self, _context: Context, pending: &mut Self::Pending) -> CancelDisposition {
        if self.cancel_async {
            pending.cancel_requested = true;
            CancelDisposition::Pending
        } else {
            self.pending_canceled.fetch_add(1, Ordering::SeqCst);
            CancelDisposition::Acknowledged
        }
    }

    fn hard_retire(&mut self, _pending: Self::Pending, _reason: RetireReason) {}

    fn close_fid(&mut self, _fid: Self::Fid) {
        self.live_fids.fetch_sub(1, Ordering::SeqCst);
    }
}

fn boxed_mem(fs: MemFs) -> Box<dyn MountTarget> {
    Box::new(LocalBackendTarget::new(fs, LocalTargetLimits::default()).expect("local mem target"))
}

fn boxed_hello() -> Box<dyn MountTarget> {
    Box::new(
        LocalBackendTarget::new(HelloBackend, LocalTargetLimits::default())
            .expect("local hello target"),
    )
}

// ---------------------------------------------------------------------------
// Edge Case #1: Walking ".." out of mounted subtrees & nested mounts (/a, /a/b)
// ---------------------------------------------------------------------------

#[test]
fn edge_case_1_dotdot_out_of_nested_mounts() {
    let mut root_fs = MemFs::new();
    root_fs.add_file(1, "root.txt", b"root");
    let a_dir = root_fs.add_dir(1, "real_a");
    root_fs.add_file(a_dir, "under_real_a.txt", b"parent-a");

    let mut mount_a_fs = MemFs::new();
    mount_a_fs.add_file(1, "from_a.txt", b"mount-a");

    let mut mount_ab_fs = MemFs::new();
    let sub = mount_ab_fs.add_dir(1, "deep");
    mount_ab_fs.add_file(sub, "leaf.txt", b"mount-ab-leaf");

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/a",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/a/b",
        TargetId(3),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    // Mount `/real_a/nested` where `/real_a` is a regular dir inside `/` (not a mount point!).
    ns.mount(
        "/real_a/nested",
        TargetId(3),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), boxed_mem(root_fs))
        .unwrap();
    backend
        .register_target(TargetId(2), boxed_mem(mount_a_fs))
        .unwrap();
    backend
        .register_target(TargetId(3), boxed_mem(mount_ab_fs))
        .unwrap();

    let mut h = ClientHarness::new(backend);
    let root_qid = h.attach(1, "/");

    // Walk into /a/b/deep, then step ".." back through /a/b -> /a -> /.
    let qids = h.walk(1, 2, &["a", "b", "deep"]);
    assert_eq!(qids.len(), 3);

    let back_to_ab = h.walk(2, 3, &[".."]);
    assert_eq!(back_to_ab.len(), 1);
    assert_eq!(back_to_ab[0], qids[1]);

    // Walk ".." from /a/b -> /a, verify we can see `from_a.txt`.
    let back_to_a = h.walk(3, 4, &["..", "from_a.txt"]);
    assert_eq!(back_to_a.len(), 2);
    assert_eq!(back_to_a[0], qids[0]);
    h.open(4, 0);
    assert_eq!(h.read(4, 0, 64), b"mount-a");

    // Walk "../.." from /a/b -> /, verify we land on root and can read `root.txt`.
    let back_to_root = h.walk(3, 5, &["..", "..", "root.txt"]);
    assert_eq!(back_to_root.len(), 3);
    assert_eq!(back_to_root[1], root_qid);
    h.open(5, 0);
    assert_eq!(h.read(5, 0, 64), b"root");

    // Walk out of `/real_a/nested` with ".." into `/real_a` (non-mount dir inside `/`).
    let q_nested = h.walk(1, 6, &["real_a", "nested"]);
    assert_eq!(q_nested.len(), 2);
    let q_parent_file = h.walk(6, 7, &["..", "under_real_a.txt"]);
    assert_eq!(q_parent_file.len(), 2);
    h.open(7, 0);
    assert_eq!(h.read(7, 0, 64), b"parent-a");

    // Walking ".." from a regular file (non-dir) must fail cleanly.
    let err = h.call(Request::Walk {
        fid: 1,
        newfid: 8,
        names: vec![String::from("root.txt"), String::from("..")],
    });
    // Partial walk: `root.txt` succeeded, `..` from file failed -> 1 qid, fid 8 not installed.
    match err {
        Reply::Walk { qids } => assert_eq!(qids.len(), 1),
        other => panic!("expected partial Rwalk, got {other:?}"),
    }

    for fid in [1, 2, 3, 4, 5, 6, 7] {
        h.clunk(fid);
    }
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #2: Multi-element Twalk crossing mount boundary + partial walk
// ---------------------------------------------------------------------------

#[test]
fn edge_case_2_multi_element_cross_mount_and_partial_walk() {
    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/a",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/a/b",
        TargetId(3),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend.register_target(TargetId(1), boxed_hello()).unwrap();
    backend.register_target(TargetId(2), boxed_hello()).unwrap();
    backend.register_target(TargetId(3), boxed_hello()).unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // Full multi-element walk crossing two mount boundaries: `/` -> `/a` -> `/a/b` -> `/a/b/hello`.
    let qids = h.walk(1, 2, &["a", "b", "hello"]);
    assert_eq!(qids.len(), 3);
    h.open(2, 0);
    assert_eq!(h.read(2, 0, 64), b"hello world\n");

    // Partial walk: `a`, `b`, `hello` succeed, `nope` fails -> returns exactly 3 Qids and no fid 3!
    let partial = h.walk(1, 3, &["a", "b", "hello", "nope"]);
    assert_eq!(partial, qids);
    assert!(matches!(
        h.call(Request::Stat { fid: 3 }),
        Reply::Error { .. }
    ));

    // Zero-element walk failing at element 0 returns Rerror (never empty Rwalk!).
    assert!(matches!(
        h.call(Request::Walk {
            fid: 1,
            newfid: 4,
            names: vec![String::from("does_not_exist")],
        }),
        Reply::Error { .. }
    ));

    // Zero-element clone (fid != newfid) AND inplace no-op (fid == newfid).
    assert!(h.walk(1, 5, &[]).is_empty());
    assert!(h.walk(5, 5, &[]).is_empty());

    // In-place walk (`fid == newfid`) with non-empty names replaces fid 5 cleanly.
    let inplace = h.walk(5, 5, &["a", "hello"]);
    assert_eq!(inplace.len(), 2);
    h.open(5, 0);
    assert_eq!(h.read(5, 0, 64), b"hello world\n");

    for fid in [1, 2, 5] {
        h.clunk(fid);
    }
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #3: Union priority (Before/After/Replace/unmount) + shallow union
// ---------------------------------------------------------------------------

#[test]
fn edge_case_3_union_priority_and_shallow_semantics() {
    let mut base_fs = MemFs::new();
    base_fs.add_file(1, "shared.txt", b"from-base");
    base_fs.add_file(1, "base_only.txt", b"base-only");
    let base_dir = base_fs.add_dir(1, "dir");
    base_fs.add_file(base_dir, "lower_child.txt", b"lower-dir-child");

    let mut before_fs = MemFs::new();
    before_fs.add_file(1, "shared.txt", b"from-before");
    before_fs.add_file(1, "before_only.txt", b"before-only");
    let before_dir = before_fs.add_dir(1, "dir");
    before_fs.add_file(before_dir, "upper_child.txt", b"upper-dir-child");

    let mut after_fs = MemFs::new();
    after_fs.add_file(1, "shared.txt", b"from-after");
    after_fs.add_file(1, "after_only.txt", b"after-only");

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(2),
        "/",
        MountMode::Before,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(3),
        "/",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), boxed_mem(base_fs))
        .unwrap();
    backend
        .register_target(TargetId(2), boxed_mem(before_fs))
        .unwrap();
    backend
        .register_target(TargetId(3), boxed_mem(after_fs))
        .unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // `Before` shadows `base` for `shared.txt`.
    assert_eq!(h.walk(1, 2, &["u", "shared.txt"]).len(), 2);
    h.open(2, 0);
    assert_eq!(h.read(2, 0, 64), b"from-before");

    // `After` falls back when upper layers don't contain `after_only.txt`.
    assert_eq!(h.walk(1, 3, &["u", "after_only.txt"]).len(), 2);
    h.open(3, 0);
    assert_eq!(h.read(3, 0, 64), b"after-only");

    // Shallow union semantics: `dir` matches in `before_fs`, so `["u", "dir", "lower_child.txt"]`
    // stays in `before_fs` and MUST NOT fall through to `base_fs/dir/lower_child.txt`!
    let partial = h.walk(1, 4, &["u", "dir", "lower_child.txt"]);
    assert_eq!(partial.len(), 2); // `u` and `dir` walked, `lower_child.txt` failed!

    // Meanwhile `upper_child.txt` in `before_fs/dir` succeeds.
    assert_eq!(h.walk(1, 4, &["u", "dir", "upper_child.txt"]).len(), 3);
    h.open(4, 0);
    assert_eq!(h.read(4, 0, 64), b"upper-dir-child");

    // Explicit mount at `/u/dir` overrides shallow union and exposes `lower_child.txt`!
    h.server
        .backend_mut()
        .namespace_mut()
        .mount(
            "/u/dir",
            TargetId(1),
            "/dir",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
    assert_eq!(h.walk(1, 5, &["u", "dir", "lower_child.txt"]).len(), 3);
    h.open(5, 0);
    assert_eq!(h.read(5, 0, 64), b"lower-dir-child");

    // `Replace` at `/u` discards prior mounts; `unmount` exposes parent mount `/`.
    h.server
        .backend_mut()
        .namespace_mut()
        .mount(
            "/u",
            TargetId(3),
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
    assert_eq!(h.walk(1, 6, &["u", "shared.txt"]).len(), 2);
    h.open(6, 0);
    assert_eq!(h.read(6, 0, 64), b"from-after");

    h.server
        .backend_mut()
        .namespace_mut()
        .unmount("/u", None)
        .unwrap();
    // `/u` no longer exists in root (`TargetId(1)`).
    assert!(matches!(
        h.call(Request::Walk {
            fid: 1,
            newfid: 7,
            names: vec![String::from("u")],
        }),
        Reply::Error { .. }
    ));

    for fid in [1, 2, 3, 4, 5, 6] {
        h.clunk(fid);
    }
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #4: Union readdir across small Tread buffers, dedup, rewind, bad seek
// ---------------------------------------------------------------------------

#[test]
fn edge_case_4_union_readdir_small_buffers_dedup_rewind_and_bad_seek() {
    let mut upper = MemFs::new();
    upper.add_file(1, "alpha", b"upper-alpha");
    upper.add_file(1, "shared", b"upper-shared");

    let mut lower = MemFs::new();
    lower.add_file(1, "shared", b"lower-shared-longer-content");
    lower.add_file(1, "beta", b"lower-beta");
    lower.add_file(1, "gamma", b"lower-gamma");

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/",
        TargetId(2),
        "/",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), boxed_mem(upper))
        .unwrap();
    backend
        .register_target(TargetId(2), boxed_mem(lower))
        .unwrap();

    let mut h = ClientHarness::new(backend);
    let union_qid = h.attach(1, "/");
    assert_ne!(union_qid.kind & 0x80, 0);

    // Union Tstat reports the synthetic union directory Qid.
    let st = h.stat(1);
    assert_eq!(st.qid, union_qid);
    assert_ne!(st.mode & DMDIR, 0);

    h.open(1, 0);

    // Non-zero seek before reading offset 0 must fail cleanly.
    assert!(matches!(
        h.call(Request::Read {
            fid: 1,
            offset: 12,
            count: 256,
        }),
        Reply::Error { .. }
    ));

    // Read using tiny 80-byte buffer (each Stat record is ~65-75 bytes -> forces 1 record per chunk!).
    let mut all_stats = Vec::new();
    let mut offset = 0u64;
    let mut chunks = 0usize;
    loop {
        let data = h.read(1, offset, 80);
        if data.is_empty() {
            break;
        }
        chunks += 1;
        // Every individual chunk must decode cleanly (never split a Stat record!).
        let chunk_stats = decode_stat_stream(&data).expect("chunk must contain whole Stat records");
        assert!(!chunk_stats.is_empty());
        all_stats.extend(chunk_stats);
        offset += data.len() as u64;
    }
    assert!(chunks >= 4, "expected multiple small chunks, got {chunks}");
    let names: Vec<&str> = all_stats.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, vec!["alpha", "shared", "beta", "gamma"]);
    // Dedup kept upper's `shared` (`"upper-shared"` len 12, not lower's len 27!).
    let shared_stat = all_stats.iter().find(|s| s.name == "shared").unwrap();
    assert_eq!(shared_stat.length, b"upper-shared".len() as u64);

    // Invalid non-zero seek fails cleanly.
    assert!(matches!(
        h.call(Request::Read {
            fid: 1,
            offset: 1,
            count: 256,
        }),
        Reply::Error { .. }
    ));

    // Rewind to offset 0 re-reads all 4 entries cleanly.
    let full = h.read(1, 0, 4096);
    let rewound = decode_stat_stream(&full).expect("rewound stat stream");
    assert_eq!(rewound.len(), 4);

    // Buffer smaller than a single Stat record returns clean error without panicking.
    assert!(matches!(
        h.call(Request::Read {
            fid: 1,
            offset: 0,
            count: 20,
        }),
        Reply::Error { .. }
    ));

    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #5: Tcreate routing (first MCREATE layer; refused when none / RO)
// ---------------------------------------------------------------------------

#[test]
fn edge_case_5_create_routes_to_first_mcreate_layer_and_refuses_otherwise() {
    let ro_fs = MemFs::new();
    let rw_no_create_fs = MemFs::new();
    let mcreate_first_fs = MemFs::new();
    let mcreate_second_fs = MemFs::new();

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    // `/u`: [RO (1), RW-no-create (2), MCREATE (3), MCREATE (4)]
    ns.mount(
        "/u",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(2),
        "/",
        MountMode::After,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(3),
        "/",
        MountMode::After,
        MountFlags::create(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(4),
        "/",
        MountMode::After,
        MountFlags::create(),
    )
    .unwrap();
    // `/nocreate`: [RO (1), RW-no-create (2)]
    ns.mount(
        "/nocreate",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/nocreate",
        TargetId(2),
        "/",
        MountMode::After,
        MountFlags::read_write(),
    )
    .unwrap();
    // `/direct_mcreate`: single target 3 with MCREATE
    ns.mount(
        "/direct_mcreate",
        TargetId(3),
        "/",
        MountMode::Replace,
        MountFlags::create(),
    )
    .unwrap();
    // `/direct_rw`: single target 4 without MCREATE
    ns.mount(
        "/direct_rw",
        TargetId(4),
        "/",
        MountMode::Replace,
        MountFlags::read_write(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), boxed_mem(ro_fs))
        .unwrap();
    backend
        .register_target(TargetId(2), boxed_mem(rw_no_create_fs))
        .unwrap();
    backend
        .register_target(TargetId(3), boxed_mem(mcreate_first_fs))
        .unwrap();
    backend
        .register_target(TargetId(4), boxed_mem(mcreate_second_fs))
        .unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // Create in `/u` must land in TargetId(3) (first MCREATE layer)!
    assert_eq!(h.walk(1, 2, &["u"]).len(), 1);
    h.create(2, "created.txt", 0o644, 2);
    assert_eq!(h.write(2, 0, b"hello mcreate"), 13);
    h.clunk(2);

    // Verify `created.txt` exists in `/direct_mcreate` (TargetId(3)), NOT in `/direct_rw` (TargetId(4)).
    assert_eq!(h.walk(1, 3, &["direct_mcreate", "created.txt"]).len(), 2);
    h.open(3, 0);
    assert_eq!(h.read(3, 0, 64), b"hello mcreate");
    h.clunk(3);

    assert!(matches!(
        h.call(Request::Walk {
            fid: 1,
            newfid: 4,
            names: vec![String::from("direct_rw"), String::from("created.txt")],
        }),
        Reply::Walk { qids } if qids.len() == 1
    ));

    // Create in `/nocreate` (union with no MCREATE layer) is refused cleanly.
    assert_eq!(h.walk(1, 5, &["nocreate"]).len(), 1);
    assert!(matches!(
        h.call(Request::Create {
            fid: 5,
            name: String::from("nope.txt"),
            perm: 0o644,
            mode: 2,
        }),
        Reply::Error { .. }
    ));
    h.clunk(5);

    // Create in `/direct_rw` (single layer without MCREATE) is refused cleanly.
    assert_eq!(h.walk(1, 6, &["direct_rw"]).len(), 1);
    assert!(matches!(
        h.call(Request::Create {
            fid: 6,
            name: String::from("nope.txt"),
            perm: 0o644,
            mode: 2,
        }),
        Reply::Error { .. }
    ));
    h.clunk(6);

    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #6: Read-only enforcement on Topen, Twrite, Tcreate, Tremove, Twstat
// ---------------------------------------------------------------------------

#[test]
fn edge_case_6_read_only_enforcement() {
    let mut fs = MemFs::new();
    fs.add_file(1, "doc.txt", b"immutable");

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend.register_target(TargetId(1), boxed_mem(fs)).unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // Tcreate refused on read-only dir.
    assert!(matches!(
        h.call(Request::Create {
            fid: 1,
            name: String::from("new.txt"),
            perm: 0o644,
            mode: 0,
        }),
        Reply::Error { .. }
    ));

    // Topen with OWRITE (1), ORDWR (2), OTRUNC (0x10), ORCLOSE (0x40) all refused!
    assert_eq!(h.walk(1, 2, &["doc.txt"]).len(), 1);
    for bad_mode in [1u8, 2, 0x10, 0x40, 0x11, 0x42] {
        assert!(
            matches!(
                h.call(Request::Open {
                    fid: 2,
                    mode: bad_mode,
                }),
                Reply::Error { .. }
            ),
            "expected error for mode 0x{bad_mode:02x}"
        );
    }

    // Twstat refused on read-only fid.
    let st = h.stat(2);
    assert!(matches!(
        h.call(Request::Wstat { fid: 2, stat: st }),
        Reply::Error { .. }
    ));

    // OEXEC (3) and OREAD (0) succeed on read-only fid.
    assert_eq!(h.walk(1, 3, &["doc.txt"]).len(), 1);
    h.open(3, 3);
    assert_eq!(h.read(3, 0, 64), b"immutable");
    h.clunk(3);

    h.open(2, 0);
    assert_eq!(h.read(2, 0, 64), b"immutable");

    // Twrite refused on read-only open fid.
    assert!(matches!(
        h.call(Request::Write {
            fid: 2,
            offset: 0,
            data: b"mutated".to_vec(),
        }),
        Reply::Error { .. }
    ));

    // Tremove refused on read-only fid (note ServerCore retires fid 2 on Rerror for Tremove!).
    assert!(matches!(
        h.call(Request::Remove { fid: 2 }),
        Reply::Error { .. }
    ));

    // Verify file still exists intact and downstream fid was cleanly clunked!
    assert_eq!(h.walk(1, 4, &["doc.txt"]).len(), 1);
    h.open(4, 0);
    assert_eq!(h.read(4, 0, 64), b"immutable");
    h.clunk(4);
    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #7: Unmount while a fid is open — zero leaked fids
// ---------------------------------------------------------------------------

#[test]
fn edge_case_7_unmount_while_fid_open_no_leaks() {
    let root_fs = MemFs::new();
    let mut sub_fs = MemFs::new();
    sub_fs.add_file(1, "secret.txt", b"still-readable");
    let sub_live_fids = Arc::clone(&sub_fs.live_fids);

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/sub",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), boxed_mem(root_fs))
        .unwrap();
    backend
        .register_target(TargetId(2), boxed_mem(sub_fs))
        .unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");
    assert_eq!(h.walk(1, 2, &["sub", "secret.txt"]).len(), 2);
    h.open(2, 0);

    // Unmount `/sub` while fid 2 is open!
    assert_eq!(
        h.server
            .backend_mut()
            .namespace_mut()
            .unmount("/sub", None)
            .unwrap(),
        1
    );

    // Open fid 2 keeps working cleanly.
    assert_eq!(h.read(2, 0, 64), b"still-readable");
    assert_eq!(h.stat(2).name, "secret.txt");

    // New walks no longer see `/sub`.
    assert!(matches!(
        h.call(Request::Walk {
            fid: 1,
            newfid: 3,
            names: vec![String::from("sub"), String::from("secret.txt")],
        }),
        Reply::Error { .. }
    ));

    // Clunking fid 2 releases its downstream fid cleanly (only LocalBackendTarget root fid remains).
    h.clunk(2);
    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
    assert_eq!(sub_live_fids.load(Ordering::SeqCst), 1); // root fid 0 only
    drop(h);
    assert_eq!(sub_live_fids.load(Ordering::SeqCst), 0); // root fid 0 closed on Drop!
}

// ---------------------------------------------------------------------------
// Edge Case #8: Fault isolation — unhealthy target fails only its own ops
// ---------------------------------------------------------------------------

#[test]
fn edge_case_8_fault_isolation_unhealthy_target() {
    let mut a_fs = MemFs::new();
    a_fs.add_file(1, "a.txt", b"healthy-a");
    let mut b_fs = MemFs::new();
    b_fs.add_file(1, "b.txt", b"healthy-b");

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/a",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/b",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    // Union `/u` spans both targets (1 and 2).
    ns.mount(
        "/u",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(1),
        "/",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut target_b =
        LocalBackendTarget::new(b_fs, LocalTargetLimits::default()).expect("target b");
    target_b.mark_unhealthy();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), boxed_mem(a_fs))
        .unwrap();
    backend
        .register_target(TargetId(2), Box::new(target_b))
        .unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // Mount `/b` fails cleanly.
    assert!(matches!(
        h.call(Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![String::from("b")],
        }),
        Reply::Error { .. }
    ));

    // Sibling mount `/a` keeps serving normally.
    assert_eq!(h.walk(1, 2, &["a", "a.txt"]).len(), 2);
    h.open(2, 0);
    assert_eq!(h.read(2, 0, 64), b"healthy-a");
    h.clunk(2);

    // Union `/u` still serves entries from healthy layer TargetId(1) despite unhealthy TargetId(2)!
    assert_eq!(h.walk(1, 3, &["u"]).len(), 1);
    h.open(3, 0);
    let stats = decode_stat_stream(&h.read(3, 0, 4096)).unwrap();
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].name, "a.txt");
    h.clunk(3);

    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Edge Case #9: Tflush cancellation on blocked Pending read + Tversion reset
// ---------------------------------------------------------------------------

#[test]
fn edge_case_9_tflush_cancellation_immediate_and_async_plus_reset() {
    for cancel_async in [false, true] {
        let mut fs = MemFs::new();
        fs.add_file(1, "slow.txt", b"eventually");
        let live_fids = Arc::clone(&fs.live_fids);
        let block_reads = Arc::clone(&fs.block_reads);
        let pending_canceled = Arc::clone(&fs.pending_canceled);
        fs.cancel_async = cancel_async;

        let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
        ns.mount(
            "/",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
        let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
        backend.register_target(TargetId(1), boxed_mem(fs)).unwrap();

        let mut h = ClientHarness::new(backend);
        h.attach(1, "/");
        assert_eq!(h.walk(1, 2, &["slow.txt"]).len(), 1);
        h.open(2, 0);

        // Start a blocked Pending read.
        block_reads.store(true, Ordering::SeqCst);
        let read_tag = h.send(Request::Read {
            fid: 2,
            offset: 0,
            count: 64,
        });
        assert!(h.server.front().is_none());
        assert_eq!(h.server.backend().active_pending_ops(), 1);

        // Issue Tflush for `read_tag`.
        let flush_tag = h.send(Request::Flush { oldtag: read_tag });
        if cancel_async {
            // Async cancel settles after polling backend.
            assert!(h.server.front().is_none());
            let _ = h.server.poll_backend(8);
        }

        let replies = h.drain_all_replies();
        assert_eq!(replies, vec![(flush_tag, Reply::Flush)]);
        assert_eq!(pending_canceled.load(Ordering::SeqCst), 1);
        assert_eq!(h.server.backend().active_pending_ops(), 0);

        // Subsequent non-blocked read on the same fid works cleanly.
        block_reads.store(false, Ordering::SeqCst);
        assert_eq!(h.read(2, 0, 64), b"eventually");

        // Trigger a Tversion session reset (`RetireReason::Reset`) while fids are still open!
        h.version(8192);
        assert_eq!(h.server.backend().active_target_fids(), 0);
        assert_eq!(h.server.backend().active_pending_ops(), 0);
        assert_eq!(live_fids.load(Ordering::SeqCst), 1); // re-attached root fid 0 only!

        // New session can immediately attach and read cleanly after reset!
        h.attach(10, "/");
        assert_eq!(h.walk(10, 11, &["slow.txt"]).len(), 1);
        h.open(11, 0);
        assert_eq!(h.read(11, 0, 64), b"eventually");
        h.clunk(11);
        h.clunk(10);
        assert_eq!(h.server.backend().active_target_fids(), 0);
        drop(h);
        assert_eq!(live_fids.load(Ordering::SeqCst), 0);
    }
}

// ---------------------------------------------------------------------------
// Edge Case #10: Limits enforcement (max_targets, max_qids, union_limits, local)
// ---------------------------------------------------------------------------

#[test]
fn edge_case_10_limits_enforcement() {
    // Invalid zero limits rejected cleanly.
    assert_eq!(
        LocalBackendTarget::new(
            HelloBackend,
            LocalTargetLimits {
                max_fids: 0,
                max_pending: 4,
            }
        )
        .err(),
        Some(LocalTargetError::InvalidLimits)
    );
    assert_eq!(
        NamespaceBackend::new(
            Namespace::default(),
            NamespaceBackendLimits {
                max_targets: 0,
                ..NamespaceBackendLimits::default()
            }
        )
        .err(),
        Some(NamespaceBackendError::InvalidLimits)
    );

    // max_targets and duplicate target enforcement.
    let ns = Namespace::default();
    let mut backend = NamespaceBackend::new(
        ns,
        NamespaceBackendLimits {
            max_targets: 1,
            ..NamespaceBackendLimits::default()
        },
    )
    .unwrap();
    backend.register_target(TargetId(1), boxed_hello()).unwrap();
    assert_eq!(
        backend.register_target(TargetId(1), boxed_hello()).err(),
        Some(NamespaceBackendError::DuplicateTarget(TargetId(1)))
    );
    assert_eq!(
        backend.register_target(TargetId(2), boxed_hello()).err(),
        Some(NamespaceBackendError::TooManyTargets { count: 2, max: 1 })
    );

    // max_qids enforcement: only 1 Qid allowed -> attach succeeds (uses 1), walking `hello` fails cleanly!
    let mut ns_qid = Namespace::new(NamespaceLimits::default()).unwrap();
    ns_qid
        .mount(
            "/",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
    let mut b_qid = NamespaceBackend::new(
        ns_qid,
        NamespaceBackendLimits {
            max_qids: 1,
            ..NamespaceBackendLimits::default()
        },
    )
    .unwrap();
    b_qid.register_target(TargetId(1), boxed_hello()).unwrap();
    let mut h_qid = ClientHarness::new(b_qid);
    h_qid.attach(1, "/");
    assert_eq!(h_qid.server.backend().qid_count(), 1);
    assert!(matches!(
        h_qid.call(Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![String::from("hello")],
        }),
        Reply::Error { .. }
    ));
    h_qid.clunk(1);

    // union_limits enforcement: max_entries = 1 rejects 2-entry union dir cleanly!
    let mut u1 = MemFs::new();
    u1.add_file(1, "one", b"1");
    let mut u2 = MemFs::new();
    u2.add_file(1, "two", b"2");
    let mut ns_u = Namespace::new(NamespaceLimits::default()).unwrap();
    ns_u.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns_u.mount(
        "/",
        TargetId(2),
        "/",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();
    let mut b_u = NamespaceBackend::new(
        ns_u,
        NamespaceBackendLimits {
            union_limits: UnionLimits {
                max_entries: 1,
                max_bytes: 4096,
                max_layers: 8,
            },
            ..NamespaceBackendLimits::default()
        },
    )
    .unwrap();
    b_u.register_target(TargetId(1), boxed_mem(u1)).unwrap();
    b_u.register_target(TargetId(2), boxed_mem(u2)).unwrap();
    let mut h_u = ClientHarness::new(b_u);
    h_u.attach(1, "/");
    h_u.open(1, 0);
    assert!(matches!(
        h_u.call(Request::Read {
            fid: 1,
            offset: 0,
            count: 4096,
        }),
        Reply::Error { .. }
    ));
    h_u.clunk(1);

    // LocalTargetLimits::max_fids = 1 enforcement.
    let mut ns_f = Namespace::new(NamespaceLimits::default()).unwrap();
    ns_f.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    let mut b_f = NamespaceBackend::new(ns_f, NamespaceBackendLimits::default()).unwrap();
    b_f.register_target(
        TargetId(1),
        Box::new(
            LocalBackendTarget::new(
                HelloBackend,
                LocalTargetLimits {
                    max_fids: 1,
                    max_pending: 4,
                },
            )
            .unwrap(),
        ),
    )
    .unwrap();
    let mut h_f = ClientHarness::new(b_f);
    h_f.attach(1, "/"); // uses the 1 allowed TargetFid
    assert!(matches!(
        h_f.call(Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![String::from("hello")],
        }),
        Reply::Error { .. }
    ));
    h_f.clunk(1);
}

// ---------------------------------------------------------------------------
// Edge Case #11: Qid collision prevention across two HelloBackend mounts
// ---------------------------------------------------------------------------

#[test]
fn edge_case_11_qid_collision_prevention_two_hello_backends() {
    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/a",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/b",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    // Also mount a union `/u` containing TargetId(2) before TargetId(1).
    ns.mount(
        "/u",
        TargetId(2),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    ns.mount(
        "/u",
        TargetId(1),
        "/",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();

    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend.register_target(TargetId(1), boxed_hello()).unwrap();
    backend.register_target(TargetId(2), boxed_hello()).unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // Walk `/a/hello` and `/b/hello`: both have raw Qid.path == 1 in HelloBackend,
    // so NamespaceBackend MUST remap them to distinct synthetic Qid.path values!
    let qa = h.walk(1, 2, &["a", "hello"]);
    let qb = h.walk(1, 3, &["b", "hello"]);
    assert_eq!(qa.len(), 2);
    assert_eq!(qb.len(), 2);
    assert_ne!(
        qa[0].path, qb[0].path,
        "/a and /b roots must have distinct Qid.path"
    );
    assert_ne!(
        qa[1].path, qb[1].path,
        "/a/hello and /b/hello must have distinct Qid.path"
    );

    // Tstat on `/a/hello` and `/b/hello` must match the remapped Twalk Qids!
    let stat_a = h.stat(2);
    let stat_b = h.stat(3);
    assert_eq!(stat_a.qid, qa[1]);
    assert_eq!(stat_b.qid, qb[1]);
    assert_ne!(stat_a.qid.path, stat_b.qid.path);

    // Topen on `/a/hello` and `/b/hello` must match the remapped Qids!
    assert_eq!(h.open(2, 0), qa[1]);
    assert_eq!(h.open(3, 0), qb[1]);

    // Concrete directory readdir of `/a` and `/b` must also expose remapped Qids matching Twalk/Tstat!
    assert_eq!(h.walk(1, 4, &["a"]).len(), 1);
    h.open(4, 0);
    let dir_a = decode_stat_stream(&h.read(4, 0, 4096)).unwrap();
    assert_eq!(dir_a.len(), 1);
    assert_eq!(dir_a[0].name, "hello");
    assert_eq!(dir_a[0].qid, qa[1]);

    assert_eq!(h.walk(1, 5, &["b"]).len(), 1);
    h.open(5, 0);
    let dir_b = decode_stat_stream(&h.read(5, 0, 4096)).unwrap();
    assert_eq!(dir_b.len(), 1);
    assert_eq!(dir_b[0].name, "hello");
    assert_eq!(dir_b[0].qid, qb[1]);

    // Union directory `/u` has its own distinct synthetic directory Qid, and its readdir
    // exposes `hello` with TargetId(2)'s remapped Qid (`qb[1]`, because TargetId(2) has priority)!
    let qu = h.walk(1, 6, &["u"]);
    assert_eq!(qu.len(), 1);
    assert_ne!(qu[0].path, qa[0].path);
    assert_ne!(qu[0].path, qb[0].path);
    h.open(6, 0);
    let dir_u = decode_stat_stream(&h.read(6, 0, 4096)).unwrap();
    assert_eq!(dir_u.len(), 1);
    assert_eq!(dir_u[0].name, "hello");
    assert_eq!(dir_u[0].qid, qb[1]);

    for fid in [1, 2, 3, 4, 5, 6] {
        h.clunk(fid);
    }
    assert_eq!(h.server.backend().active_target_fids(), 0);
}

// ---------------------------------------------------------------------------
// Writable Twrite / Twstat / Tremove (success + error) & zero double-clunk
// ---------------------------------------------------------------------------

#[test]
fn writable_wstat_and_remove_no_double_clunk() {
    let mut fs = MemFs::new();
    fs.add_file(1, "edit.txt", b"initial");
    let live_fids = Arc::clone(&fs.live_fids);

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::create(),
    )
    .unwrap();
    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend.register_target(TargetId(1), boxed_mem(fs)).unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");

    // Walk, Twstat mode, Topen, Twrite, Tread, then Tremove.
    assert_eq!(h.walk(1, 2, &["edit.txt"]).len(), 1);
    let mut st = h.stat(2);
    st.mode = 0o600;
    assert_eq!(h.call(Request::Wstat { fid: 2, stat: st }), Reply::Wstat);
    assert_eq!(h.stat(2).mode, 0o600);

    h.open(2, 2); // ORDWR
    assert_eq!(h.write(2, 0, b"updated!"), 8);
    assert_eq!(h.read(2, 0, 64), b"updated!");

    // Successful Tremove retires fid 2 cleanly once (no double-clunk).
    assert_eq!(h.call(Request::Remove { fid: 2 }), Reply::Remove);
    assert!(matches!(
        h.call(Request::Walk {
            fid: 1,
            newfid: 3,
            names: vec![String::from("edit.txt")],
        }),
        Reply::Error { .. }
    ));

    // Failing Tremove (cannot remove root) ALSO retires fid 4 cleanly once (no double-clunk).
    assert!(h.walk(1, 4, &[]).is_empty());
    assert!(matches!(
        h.call(Request::Remove { fid: 4 }),
        Reply::Error { .. }
    ));

    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
    assert_eq!(live_fids.load(Ordering::SeqCst), 1); // root fid 0 only
    drop(h);
    assert_eq!(live_fids.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------
// Async LocalBackendTarget pending Attach + pending Read completion
// ---------------------------------------------------------------------------

struct DelayedAttachBackend {
    ready: Arc<AtomicBool>,
    inner: MemFs,
}

enum DelayedPending {
    Attach,
    Inner(MemPendingRead),
}

impl Backend for DelayedAttachBackend {
    type Fid = MemFid;
    type Pending = DelayedPending;

    fn start(
        &mut self,
        context: Context,
        request: &Request,
        fids: &FidTable<Self::Fid>,
    ) -> ninep_server::Start<Self::Fid, Self::Pending> {
        if matches!(request, Request::Attach { .. }) && !self.ready.load(Ordering::SeqCst) {
            return ninep_server::Start::Pending(DelayedPending::Attach);
        }
        match self.inner.start(context, request, fids) {
            ninep_server::Start::Ready(r) => ninep_server::Start::Ready(r),
            ninep_server::Start::Pending(p) => {
                ninep_server::Start::Pending(DelayedPending::Inner(p))
            }
        }
    }

    fn poll(&mut self, context: Context, pending: &mut Self::Pending) -> BackendEvent<Self::Fid> {
        match pending {
            DelayedPending::Attach => {
                if !self.ready.load(Ordering::SeqCst) {
                    return BackendEvent::Pending;
                }
                let qid = self.inner.qid_of(1).expect("root");
                let fid = self.inner.new_fid(1);
                BackendEvent::Reply(Ok(BackendReply {
                    reply: Reply::Attach { qid },
                    replacement: Some(fid),
                }))
            }
            DelayedPending::Inner(p) => self.inner.poll(context, p),
        }
    }

    fn cancel(&mut self, context: Context, pending: &mut Self::Pending) -> CancelDisposition {
        match pending {
            DelayedPending::Attach => CancelDisposition::Acknowledged,
            DelayedPending::Inner(p) => self.inner.cancel(context, p),
        }
    }

    fn hard_retire(&mut self, pending: Self::Pending, reason: RetireReason) {
        if let DelayedPending::Inner(p) = pending {
            self.inner.hard_retire(p, reason);
        }
    }

    fn close_fid(&mut self, fid: Self::Fid) {
        self.inner.close_fid(fid);
    }
}

#[test]
fn async_pending_attach_and_pending_read_complete_cleanly() {
    let attach_ready = Arc::new(AtomicBool::new(false));
    let mut mem = MemFs::new();
    mem.add_file(1, "async.txt", b"async-payload");
    let block_reads = Arc::clone(&mem.block_reads);
    let release_reads = Arc::clone(&mem.release_reads);

    let target = LocalBackendTarget::new(
        DelayedAttachBackend {
            ready: Arc::clone(&attach_ready),
            inner: mem,
        },
        LocalTargetLimits::default(),
    )
    .expect("pending attach succeeds");
    assert!(target.root_qid().is_none());

    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    let mut backend = NamespaceBackend::new(ns, NamespaceBackendLimits::default()).unwrap();
    backend
        .register_target(TargetId(1), Box::new(target))
        .unwrap();

    // Before attach finishes, drive_targets polls without completing.
    let _ = backend.drive_targets(1);
    assert!(backend.target(TargetId(1)).unwrap().root_qid().is_none());

    // Release attach and drive targets -> root_qid becomes available!
    attach_ready.store(true, Ordering::SeqCst);
    let worked = backend.drive_targets(4);
    assert!(worked >= 1);
    assert!(backend.target(TargetId(1)).unwrap().root_qid().is_some());

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");
    assert_eq!(h.walk(1, 2, &["async.txt"]).len(), 1);
    h.open(2, 0);

    // Issue a pending read, poll while blocked, then release and poll to completion.
    block_reads.store(true, Ordering::SeqCst);
    let tag = h.send(Request::Read {
        fid: 2,
        offset: 0,
        count: 64,
    });
    assert!(h.server.front().is_none());
    let _ = h.server.poll_backend(2);
    assert!(h.server.front().is_none());

    release_reads.store(true, Ordering::SeqCst);
    let _ = h.server.poll_backend(4);
    let (rtag, reply) = h.drain_one_reply();
    assert_eq!(rtag, tag);
    assert_eq!(
        reply,
        Reply::Read {
            data: b"async-payload".to_vec()
        }
    );

    h.clunk(2);
    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
    assert_eq!(h.server.backend().active_pending_ops(), 0);
}

#[test]
fn unregister_target_prunes_qids_across_churn_past_max_qids() {
    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    let root_id = TargetId(1);
    ns.mount(
        "/",
        root_id,
        "/",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let limits = NamespaceBackendLimits {
        max_qids: 8,
        ..NamespaceBackendLimits::default()
    };
    let mut backend = NamespaceBackend::new(ns, limits).unwrap();
    backend
        .register_target(
            root_id,
            Box::new(LocalBackendTarget::new(HelloBackend, LocalTargetLimits::default()).unwrap()),
        )
        .unwrap();

    let mut h = ClientHarness::new(backend);
    h.attach(1, "/");
    let baseline_qids = h.server.backend().qid_count();
    let mut seen_hello_paths = std::collections::BTreeSet::new();

    // Churn 24 distinct targets (3x max_qids = 8): unregister_target must prune Qid mappings
    // without reusing previously allocated synthetic Qid paths.
    for round in 0..24u64 {
        let dyn_id = TargetId(100 + round);
        h.server
            .backend_mut()
            .register_target(
                dyn_id,
                Box::new(
                    LocalBackendTarget::new(HelloBackend, LocalTargetLimits::default()).unwrap(),
                ),
            )
            .unwrap();
        h.server
            .backend_mut()
            .namespace_mut()
            .mount(
                "/dyn",
                dyn_id,
                "/",
                MountMode::Replace,
                MountFlags::read_only(),
            )
            .unwrap();

        let qids = h.walk(1, 2, &["dyn", "hello"]);
        assert_eq!(qids.len(), 2);
        assert!(
            seen_hello_paths.insert(qids[1].path),
            "synthetic Qid path {} was reused on round {round}",
            qids[1].path
        );
        assert!(h.server.backend().qid_count() <= limits.max_qids);

        h.clunk(2);
        h.server
            .backend_mut()
            .namespace_mut()
            .unmount("/dyn", None)
            .unwrap();
        assert!(h.server.backend_mut().unregister_target(dyn_id).is_some());
        assert_eq!(h.server.backend().qid_count(), baseline_qids);
    }

    h.clunk(1);
    assert_eq!(h.server.backend().active_target_fids(), 0);
    assert_eq!(h.server.backend().active_pending_ops(), 0);
}
