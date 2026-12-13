#![allow(dead_code)]
use ninep_client::AdmissionError;
use ninep_client::CancelId;
use ninep_client::ClientCore;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::RequestId;
use ninep_transport::FrameId;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;

#[derive(Debug)]
pub struct Observation {
    pub front: Vec<u8>,
    pub regular_slots: usize,
    pub raw: String,
}
struct Published {
    id: FrameId,
    bytes: Vec<u8>,
    written: usize,
    tag: u16,
}
pub struct Driver {
    core: ClientCore,
    requests: [Option<RequestId>; 2],
    cancels: [Option<CancelId>; 2],
    request_frames: [Option<Published>; 2],
    flush_frames: [Option<Published>; 2],
    setup: Vec<String>,
}
pub fn quoted(text: &str) -> String {
    // Inputs/Debug records in this adapter are ASCII; no Rust-only escapes occur.
    assert!(text.is_ascii() && !text.contains('\0'));
    format!("{text:?}")
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
impl Default for Driver {
    fn default() -> Self {
        Self::new()
    }
}
impl Driver {
    pub fn new() -> Self {
        let mut core = ClientCore::new(Limits {
            max_frame: 256,
            regular_slots: 1,
            control_slots: 1,
            fid_slots: 2,
            output_bytes: 512,
            completion_bytes: 512,
            completion_slots: 2,
        })
        .unwrap();
        let version = core.begin_version(256).unwrap();
        let mut setup = vec![format!("begin_version: {version:?}")];
        setup.push(Self::finish_setup(
            &mut core,
            Reply::Version {
                msize: 256,
                version: "9P2000".into(),
            },
        ));
        for fid in 1..=2 {
            let id = core
                .submit(&Request::Attach {
                    fid,
                    afid: u32::MAX,
                    uname: "replay".into(),
                    aname: "model".into(),
                })
                .unwrap();
            setup.push(format!("attach: {id:?}"));
            setup.push(Self::finish_setup(
                &mut core,
                Reply::Attach {
                    qid: Qid {
                        kind: 0,
                        version: 0,
                        path: fid as u64,
                    },
                },
            ));
        }
        Self {
            core,
            requests: [None; 2],
            cancels: [None; 2],
            request_frames: [None, None],
            flush_frames: [None, None],
            setup,
        }
    }
    fn finish_setup(core: &mut ClientCore, reply: Reply) -> String {
        let (id, bytes) = core.front().unwrap();
        let packet = Packet::decode(bytes).unwrap();
        let frame = hex(bytes);
        let count = bytes.len();
        assert_eq!(core.written(id, count).unwrap(), Some(id));
        let input = reply.to_packet(packet.tag).unwrap();
        let input_hex = hex(&input.encode().unwrap());
        core.receive(input).unwrap();
        format!(
            "request {frame}; reply {input_hex}; completion {:?}",
            core.completion().unwrap()
        )
    }
    pub fn setup_json(&self) -> String {
        format!(
            "{{\"setup\":[{}],\"initial\":{}}}",
            self.setup
                .iter()
                .map(|s| quoted(s))
                .collect::<Vec<_>>()
                .join(","),
            self.observe("{\"kind\":\"Init\"}").raw
        )
    }
    pub fn step(&mut self, action: &str, generation: usize, count: usize) -> Observation {
        assert!((1..=2).contains(&generation));
        let i = generation - 1;
        assert_eq!(
            count,
            usize::from(matches!(action, "WriteRequest" | "WriteFlush"))
        );
        let call = match action {
            "Submit" => {
                let result = self.core.submit(&Request::Open {
                    fid: generation as u32,
                    mode: 2,
                });
                match result {
                    Ok(id) => {
                        self.requests[i] = Some(id);
                        let (frame, bytes) = self.core.front().unwrap();
                        let packet = Packet::decode(bytes).unwrap();
                        let published = Published {
                            id: frame,
                            bytes: bytes.to_vec(),
                            written: 0,
                            tag: packet.tag,
                        };
                        let raw = format!(
                            "{{\"kind\":\"Submit\",\"id\":{},\"tag\":{},\"bytes\":{}}}",
                            quoted(&format!("{id:?}")),
                            packet.tag,
                            quoted(&hex(bytes))
                        );
                        self.request_frames[i] = Some(published);
                        raw
                    }
                    Err(error) => Self::error(error),
                }
            }
            "Cancel" | "CancelAgainSameId" | "RejectStaleCancel" => {
                match self
                    .core
                    .cancel(self.requests[i].expect("actual prior request identity"))
                {
                    Ok(id) => {
                        let same = self.cancels[i].is_none_or(|old| old == id);
                        self.cancels[i] = Some(id);
                        format!(
                            "{{\"kind\":\"Cancel\",\"id\":{},\"same\":{same}}}",
                            quoted(&format!("{id:?}"))
                        )
                    }
                    Err(error) => Self::error(error),
                }
            }
            "WriteRequest" | "WriteFlush" => self.write(i, action == "WriteFlush"),
            "ReceiveOriginal" | "ReceiveRflush" => {
                let flush = action == "ReceiveRflush";
                let frame = if flush {
                    &self.flush_frames[i]
                } else {
                    &self.request_frames[i]
                };
                let tag = frame.as_ref().expect("actual frame identity").tag;
                let reply = if flush {
                    Reply::Flush
                } else {
                    Reply::Open {
                        qid: Qid {
                            kind: 0,
                            version: 7,
                            path: 100 + generation as u64,
                        },
                        iounit: 0,
                    }
                };
                let packet = reply.to_packet(tag).unwrap();
                let bytes = hex(&packet.encode().unwrap());
                let result = self.core.receive(packet);
                format!(
                    "{{\"kind\":\"Receive\",\"reply\":{},\"tag\":{tag},\"bytes\":{},\"result\":{}}}",
                    quoted(if flush { "Flush" } else { "Open" }),
                    quoted(&bytes),
                    quoted(&format!("{result:?}"))
                )
            }
            "ConsumeOriginal" | "ConsumeCancel" => self.consume(),
            _ => panic!("unsupported action {action}"),
        };
        let call = format!(
            "{{\"action\":{},\"generation\":{generation},\"count\":{count},\"return\":{call}}}",
            quoted(action)
        );
        self.observe(&call)
    }
    fn error(error: AdmissionError) -> String {
        format!(
            "{{\"kind\":\"Error\",\"error\":{}}}",
            quoted(&format!("{error:?}"))
        )
    }
    fn write(&mut self, index: usize, flush: bool) -> String {
        if flush && self.flush_frames[index].is_none() {
            let (id, bytes) = self.core.front().expect("actual flush head");
            let packet = Packet::decode(bytes).unwrap();
            assert_eq!(
                Request::from_packet(&packet).unwrap(),
                Request::Flush {
                    oldtag: self.request_frames[index].as_ref().unwrap().tag
                }
            );
            self.flush_frames[index] = Some(Published {
                id,
                bytes: bytes.to_vec(),
                written: 0,
                tag: packet.tag,
            });
        }
        let frame = if flush {
            &mut self.flush_frames[index]
        } else {
            &mut self.request_frames[index]
        }
        .as_mut()
        .unwrap();
        let (actual, remaining) = self.core.front().expect("published output");
        assert_eq!(
            actual, frame.id,
            "model-selected frame must be actual FIFO head"
        );
        assert_eq!(remaining, &frame.bytes[frame.written..]);
        let count = if frame.written == 0 {
            1
        } else {
            remaining.len()
        };
        let result = self.core.written(actual, count).unwrap();
        frame.written += count;
        format!(
            "{{\"kind\":\"Written\",\"frame\":{},\"id\":{},\"count\":{count},\"total\":{},\"acknowledged\":{},\"complete\":{}}}",
            quoted(if flush { "flush" } else { "request" }),
            quoted(&format!("{actual:?}")),
            frame.bytes.len(),
            frame.written,
            result.is_some()
        )
    }
    pub fn finish(&mut self) -> Observation {
        let returned = self.consume();
        self.observe(&format!("{{\"return\":{returned}}}"))
    }
    fn consume(&mut self) -> String {
        let value = self.core.completion();
        let Some(completion) = value else {
            return "{\"kind\":\"None\"}".into();
        };
        let (kind, request, cancel) = match &completion {
            Completion::Replied { id, .. } => ("Replied", *id, None),
            Completion::Cancelled { id } => ("Cancelled", *id, None),
            Completion::Failed { id, .. } => ("Failed", *id, None),
            Completion::CancelSettled { id, request, .. } => ("CancelSettled", *request, Some(*id)),
        };
        let generation = self
            .requests
            .iter()
            .position(|id| *id == Some(request))
            .map(|i| i + 1)
            .expect("returned native request identity");
        if let Some(cancel) = cancel {
            assert_eq!(self.cancels[generation - 1], Some(cancel));
        }
        format!(
            "{{\"kind\":{},\"generation\":{generation},\"detail\":{}}}",
            quoted(kind),
            quoted(&format!("{completion:?}"))
        )
    }
    fn observe(&self, call: &str) -> Observation {
        let usage = self.core.usage();
        let (front, front_json) = match self.core.front() {
            Some((id, bytes)) => (
                bytes.to_vec(),
                format!(
                    "{{\"id\":{},\"bytes\":{}}}",
                    quoted(&format!("{id:?}")),
                    quoted(&hex(bytes))
                ),
            ),
            None => (vec![], "null".into()),
        };
        let fids = (1..=2)
            .map(|fid| {
                let info = self.core.fid(fid).expect("setup fid retained");
                format!(
                    "{{\"state\":{},\"busy\":{},\"active_uses\":{},\"debug\":{}}}",
                    quoted(&format!("{:?}", info.state)),
                    info.busy,
                    info.active_uses,
                    quoted(&format!("{info:?}"))
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let raw = format!(
            "{{\"call\":{call},\"status\":{},\"close\":{},\"usage\":{{\"regular_slots\":{},\"control_slots\":{},\"completion_slots\":{},\"completion_bytes\":{},\"output_frames\":{},\"output_bytes\":{},\"active_tags\":{},\"fids\":{}}},\"fids\":[{fids}],\"front\":{front_json}}}",
            quoted(&format!("{:?}", self.core.status())),
            quoted(&format!("{:?}", self.core.close_reason())),
            usage.regular_slots,
            usage.control_slots,
            usage.completion_slots,
            usage.completion_bytes,
            usage.output_frames,
            usage.output_bytes,
            usage.active_tags,
            usage.fids
        );
        Observation {
            front,
            regular_slots: usage.regular_slots,
            raw,
        }
    }
}
