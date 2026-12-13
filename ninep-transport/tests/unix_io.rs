#![cfg(unix)]

#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::NonblockingIo;
use ninep_transport::UnixIo;
use std::cell::RefCell;
use std::fs;
use std::io;
use std::io::Read;
use std::io::Write;
use std::os::unix::net::UnixListener;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;
use support::*;

struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn temp_socket_path() -> SocketGuard {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let path = PathBuf::from(format!("/tmp/ninep-unix-{pid}-{seq}.sock"));
    let _ = fs::remove_file(&path);
    SocketGuard(path)
}

#[test]
fn unix_pair_moves_literal_frames_and_gracefully_shuts_down() {
    let (server_stream, mut client_stream) = UnixStream::pair().unwrap();
    let server = thread::spawn(move || -> io::Result<(usize, CloseCause)> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let shared = Rc::new(RefCell::new(IoState::default()));
        let mut port = FakePort::new(shared);
        port.mode = Mode::DrainReply;
        let mut driver =
            Connection::new(UnixIo::new(server_stream)?, port, DriverLimits::default()).unwrap();
        loop {
            let now = Instant::now();
            if driver.poll(now).closed {
                return Ok((
                    driver.port().incoming.len(),
                    driver.termination().unwrap().cause(),
                ));
            }
            if now >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            thread::sleep(Duration::from_millis(1));
        }
    });

    let client_result = (|| -> io::Result<[u8; 7]> {
        client_stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        client_stream.set_write_timeout(Some(Duration::from_secs(3)))?;
        client_stream.write_all(&FRAME[..3])?;
        client_stream.write_all(&FRAME[3..])?;
        let mut response = [0; 7];
        client_stream.read_exact(&mut response)?;
        assert_eq!(client_stream.read(&mut [0; 1])?, 0);
        Ok(response)
    })();

    let server_result = server.join().unwrap();
    assert_eq!(client_result.unwrap(), FRAME);
    assert_eq!(server_result.unwrap(), (1, CloseCause::Graceful));
}

#[test]
fn unix_pair_peer_drop_without_close_delivers_buffered_frame_then_eof() {
    let (server_stream, mut client_stream) = UnixStream::pair().unwrap();
    client_stream.write_all(&FRAME).unwrap();
    drop(client_stream);

    let shared = Rc::new(RefCell::new(IoState::default()));
    let port = FakePort::new(shared);
    let mut driver = Connection::new(
        UnixIo::new(server_stream).unwrap(),
        port,
        DriverLimits::default(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let now = Instant::now();
        if driver.poll(now).closed {
            break;
        }
        assert!(now < deadline, "timed out waiting for PeerEof");
        thread::sleep(Duration::from_millis(1));
    }

    assert_eq!(driver.port().incoming.len(), 1);
    assert_eq!(driver.termination().unwrap().cause(), CloseCause::PeerEof);
}

#[test]
fn unix_io_close_is_idempotent() {
    let (a, _b) = UnixStream::pair().unwrap();
    let mut io = UnixIo::new(a).unwrap();
    io.close().unwrap();
    io.close().unwrap();
}

#[test]
fn unix_listener_in_tmp_moves_frames_and_cleans_up_socket() {
    let guard = temp_socket_path();
    let listener = UnixListener::bind(&guard.0).unwrap();
    listener.set_nonblocking(true).unwrap();
    let path = guard.0.clone();

    let server = thread::spawn(move || -> io::Result<(usize, CloseCause)> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(1))
                }
                Err(error) => return Err(error),
            }
        };
        let shared = Rc::new(RefCell::new(IoState::default()));
        let mut port = FakePort::new(shared);
        port.mode = Mode::DrainReply;
        let mut driver =
            Connection::new(UnixIo::new(stream)?, port, DriverLimits::default()).unwrap();
        loop {
            let now = Instant::now();
            if driver.poll(now).closed {
                return Ok((
                    driver.port().incoming.len(),
                    driver.termination().unwrap().cause(),
                ));
            }
            if now >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            thread::sleep(Duration::from_millis(1));
        }
    });

    let client_result = (|| -> io::Result<[u8; 7]> {
        let mut stream = UnixStream::connect(&path)?;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        stream.set_write_timeout(Some(Duration::from_secs(3)))?;
        stream.write_all(&FRAME[..2])?;
        stream.write_all(&FRAME[2..])?;
        let mut response = [0; 7];
        stream.read_exact(&mut response)?;
        assert_eq!(stream.read(&mut [0; 1])?, 0);
        Ok(response)
    })();

    let server_result = server.join().unwrap();
    assert_eq!(client_result.unwrap(), FRAME);
    assert_eq!(server_result.unwrap(), (1, CloseCause::Graceful));
}
