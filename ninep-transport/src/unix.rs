use crate::NonblockingIo;
use std::io;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;

/// Owned nonblocking Unix domain stream. No reader clone or second IO owner is exposed.
#[derive(Debug)]
pub struct UnixIo {
    stream: UnixStream,
    closed: bool,
}

impl UnixIo {
    /// Puts `stream` into nonblocking mode and takes sole ownership of it.
    pub fn new(stream: UnixStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            closed: false,
        })
    }
}

impl Read for UnixIo {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.stream.read(bytes)
    }
}

impl Write for UnixIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl NonblockingIo for UnixIo {
    fn close(&mut self) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.stream.shutdown(Shutdown::Both)
    }
}
