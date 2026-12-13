#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::TcpIo;
use std::cell::RefCell;
use std::io;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::rc::Rc;
use std::thread;
use std::time::Duration;
use std::time::Instant;
use support::*;

#[test]
fn owned_tcp_adapter_moves_literal_frames_and_gracefully_shuts_down_both_halves() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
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
            Connection::new(TcpIo::new(stream)?, port, DriverLimits::default()).unwrap();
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
        let mut stream = TcpStream::connect(address)?;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        stream.set_write_timeout(Some(Duration::from_secs(3)))?;
        stream.write_all(&FRAME[..3])?;
        stream.write_all(&FRAME[3..])?;
        let mut response = [0; 7];
        stream.read_exact(&mut response)?;
        assert_eq!(stream.read(&mut [0; 1])?, 0);
        Ok(response)
    })();
    let server_result = server.join().unwrap();
    assert_eq!(client_result.unwrap(), FRAME);
    assert_eq!(server_result.unwrap(), (1, CloseCause::Graceful));
}
