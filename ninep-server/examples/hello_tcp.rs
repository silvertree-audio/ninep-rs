use ninep_server::HelloBackend;
use ninep_server::Limits;
use ninep_server::ServerCore;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::TcpIo;
use std::io::Write;
use std::io::{self};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;
use std::time::Instant;
fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let bind = match args.next() {
        None => "127.0.0.1:0".to_owned(),
        Some(flag) if flag == "--bind" => args
            .next()
            .ok_or_else(|| io::Error::other("--bind requires an address"))?,
        _ => return Err(io::Error::other("usage: hello_tcp [--bind 127.0.0.1:0]")),
    };
    if args.next().is_some() {
        return Err(io::Error::other("unexpected argument"));
    }
    let listener = TcpListener::bind(bind)?;
    listener.set_nonblocking(true)?;
    println!("LISTENING {}", listener.local_addr()?);
    io::stdout().flush()?;
    let mut connections = Vec::with_capacity(16);
    let mut cursor = 0;
    loop {
        for _ in 0..8 {
            match listener.accept() {
                Ok((stream, _)) if connections.len() < 16 => {
                    let Ok(io) = TcpIo::new(stream) else {
                        continue;
                    };
                    let Ok(core) = ServerCore::new(HelloBackend, Limits::default()) else {
                        continue;
                    };
                    let Ok(connection) = Connection::new(io, core, DriverLimits::default()) else {
                        continue;
                    };
                    connections.push(connection);
                }
                Ok((stream, _)) => drop(stream),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        let now = Instant::now();
        let count = connections.len();
        for offset in 0..count {
            connections[(cursor + offset) % count].poll(now);
        }
        if count != 0 {
            cursor = (cursor + 1) % count;
        }
        connections.retain(|c| c.termination().is_none());
        thread::sleep(Duration::from_millis(1));
    }
}
