//! Owned no-auth hello fixture client; not a CPU/authentication application.
use ninep_client::ClientCore;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::RequestId;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::TcpIo;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;
use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::thread;
use std::time::Duration;
use std::time::Instant;

type Client = Connection<TcpIo, ClientCore>;
type Result<T> = std::result::Result<T, Box<dyn Error>>;
const BOUND: Duration = Duration::from_secs(5);
const HELLO: &[u8] = b"hello world\n";
const DIRECTORY: &[u8] = &[
    60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 36, 1, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 12, 0, 0, 0, 0, 0, 0, 0, 5, 0, 104, 101, 108, 108, 111, 4, 0, 110, 111, 110, 101, 4, 0,
    110, 111, 110, 101, 0, 0,
];
fn failed(message: impl Into<String>) -> Box<dyn Error> {
    io::Error::other(message.into()).into()
}
fn wait(client: &mut Client, expected: RequestId) -> Result<Reply> {
    let deadline = Instant::now() + BOUND;
    loop {
        client.poll(Instant::now());
        if let Some(completion) = client.port_mut().completion() {
            return match completion {
                Completion::Replied { id, reply } if id == expected => Ok(reply),
                other => Err(failed(format!("unexpected completion: {other:?}"))),
            };
        }
        if let Some(reason) = client.termination() {
            return Err(failed(format!("connection ended: {reason:?}")));
        }
        if Instant::now() >= deadline {
            return Err(failed("completion deadline"));
        }
        thread::sleep(Duration::from_millis(1));
    }
}
fn call(client: &mut Client, request: Request) -> Result<Reply> {
    let id = client.port_mut().submit(&request)?;
    wait(client, id)
}
fn check(actual: Reply, expected: Reply) -> Result<()> {
    if actual != expected {
        return Err(failed(format!(
            "reply mismatch: {actual:?}; expected {expected:?}"
        )));
    }
    Ok(())
}
fn main() -> Result<()> {
    let mut arguments = std::env::args().skip(1);
    let address: SocketAddr = arguments
        .next()
        .ok_or_else(|| failed("usage: tcp_hello 127.0.0.1:PORT"))?
        .parse()?;
    if arguments.next().is_some() {
        return Err(failed("unexpected extra argument"));
    }
    let stream = TcpStream::connect_timeout(&address, BOUND)?;
    let mut client = Connection::new(
        TcpIo::new(stream)?,
        ClientCore::new(Limits::default())?,
        DriverLimits::default(),
    )?;
    let version = client.port_mut().begin_version(8192)?;
    check(
        wait(&mut client, version)?,
        Reply::Version {
            msize: 8192,
            version: "9P2000".into(),
        },
    )?;
    let root = Qid {
        kind: 0x80,
        version: 0,
        path: 0,
    };
    let hello = Qid {
        kind: 0,
        version: 0,
        path: 1,
    };
    check(
        call(
            &mut client,
            Request::Attach {
                fid: 1,
                afid: u32::MAX,
                uname: "none".into(),
                aname: String::new(),
            },
        )?,
        Reply::Attach { qid: root.clone() },
    )?;
    check(
        call(
            &mut client,
            Request::Walk {
                fid: 1,
                newfid: 2,
                names: vec!["hello".into()],
            },
        )?,
        Reply::Walk {
            qids: vec![hello.clone()],
        },
    )?;
    check(
        call(&mut client, Request::Open { fid: 2, mode: 0 })?,
        Reply::Open {
            qid: hello.clone(),
            iounit: 0,
        },
    )?;
    check(
        call(
            &mut client,
            Request::Read {
                fid: 2,
                offset: 0,
                count: 4096,
            },
        )?,
        Reply::Read {
            data: HELLO.to_vec(),
        },
    )?;
    check(
        call(
            &mut client,
            Request::Read {
                fid: 2,
                offset: HELLO.len() as u64,
                count: 4096,
            },
        )?,
        Reply::Read { data: vec![] },
    )?;
    let expected = Stat {
        kind: 0,
        dev: 0,
        qid: hello,
        mode: 0o444,
        atime: 0,
        mtime: 0,
        length: 12,
        name: "hello".into(),
        uid: "none".into(),
        gid: "none".into(),
        muid: String::new(),
    };
    check(
        call(&mut client, Request::Stat { fid: 2 })?,
        Reply::Stat {
            stat: expected.clone(),
        },
    )?;
    check(
        call(&mut client, Request::Open { fid: 1, mode: 0 })?,
        Reply::Open {
            qid: root,
            iounit: 0,
        },
    )?;
    let directory = call(
        &mut client,
        Request::Read {
            fid: 1,
            offset: 0,
            count: 4096,
        },
    )?;
    check(
        directory,
        Reply::Read {
            data: DIRECTORY.to_vec(),
        },
    )?;
    if Stat::from_bytes(DIRECTORY)? != expected {
        return Err(failed("complete directory Stat mismatch"));
    }
    check(
        call(
            &mut client,
            Request::Read {
                fid: 1,
                offset: DIRECTORY.len() as u64,
                count: 4096,
            },
        )?,
        Reply::Read { data: vec![] },
    )?;
    for fid in [2, 1] {
        check(call(&mut client, Request::Clunk { fid })?, Reply::Clunk)?;
    }
    client.close();
    println!("PASS: real client core hello and directory over TCP");
    Ok(())
}
