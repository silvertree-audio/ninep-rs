use crate::Error;
use crate::NonblockingIo;
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use std::io;
use std::io::Read;
use std::io::Write;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

struct Ring {
    buf: Box<[u8]>,
    head: usize,
    len: usize,
    writer_closed: bool,
    reader_closed: bool,
}

impl Ring {
    fn new(capacity: usize) -> Result<Self, Error> {
        let mut buf = Vec::new();
        buf.try_reserve_exact(capacity)
            .map_err(|_| Error::AllocationFailed)?;
        buf.resize(capacity, 0);
        Ok(Self {
            buf: buf.into_boxed_slice(),
            head: 0,
            len: 0,
            writer_closed: false,
            reader_closed: false,
        })
    }

    fn read(&mut self, dst: &mut [u8]) -> usize {
        let cap = self.buf.len();
        let count = dst.len().min(self.len);
        let first = count.min(cap - self.head);
        dst[..first].copy_from_slice(&self.buf[self.head..self.head + first]);
        let second = count - first;
        if second > 0 {
            dst[first..count].copy_from_slice(&self.buf[..second]);
        }
        self.head = if self.head + first == cap {
            second
        } else {
            self.head + first
        };
        self.len -= count;
        count
    }

    fn write(&mut self, src: &[u8]) -> usize {
        let cap = self.buf.len();
        let free = cap - self.len;
        let count = src.len().min(free);
        if count == 0 {
            return 0;
        }
        let tail = if self.len < cap - self.head {
            self.head + self.len
        } else {
            self.len - (cap - self.head)
        };
        let first = count.min(cap - tail);
        self.buf[tail..tail + first].copy_from_slice(&src[..first]);
        let second = count - first;
        if second > 0 {
            self.buf[..second].copy_from_slice(&src[first..count]);
        }
        self.len += count;
        count
    }
}

fn lock_ring(ring: &Mutex<Ring>) -> MutexGuard<'_, Ring> {
    ring.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Owned nonblocking in-memory transport endpoint backed by bounded byte rings.
///
/// No reader clone or second IO owner is exposed. Each direction has an
/// independent fixed-capacity ring allocated once in [`MemoryIo::pair`].
pub struct MemoryIo {
    inbound: Arc<Mutex<Ring>>,
    outbound: Arc<Mutex<Ring>>,
    closed: bool,
}

impl MemoryIo {
    /// Creates a connected pair of nonblocking in-memory endpoints.
    ///
    /// Each direction holds at most `capacity` buffered bytes before writes
    /// return [`io::ErrorKind::WouldBlock`]. Rejects zero or `> isize::MAX`
    /// capacities with [`Error::InvalidLimit`].
    pub fn pair(capacity: usize) -> Result<(Self, Self), Error> {
        if capacity == 0 || capacity > isize::MAX as usize {
            return Err(Error::InvalidLimit);
        }
        let a_to_b = Arc::new(Mutex::new(Ring::new(capacity)?));
        let b_to_a = Arc::new(Mutex::new(Ring::new(capacity)?));
        let first = Self {
            inbound: Arc::clone(&b_to_a),
            outbound: Arc::clone(&a_to_b),
            closed: false,
        };
        let second = Self {
            inbound: a_to_b,
            outbound: b_to_a,
            closed: false,
        };
        Ok((first, second))
    }

    fn shutdown(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        lock_ring(&self.outbound).writer_closed = true;
        lock_ring(&self.inbound).reader_closed = true;
    }
}

impl fmt::Debug for MemoryIo {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MemoryIo")
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl Read for MemoryIo {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let mut ring = lock_ring(&self.inbound);
        if ring.reader_closed {
            return Ok(0);
        }
        if ring.len > 0 {
            return Ok(ring.read(bytes));
        }
        if ring.writer_closed {
            return Ok(0);
        }
        Err(io::ErrorKind::WouldBlock.into())
    }
}

impl Write for MemoryIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let mut ring = lock_ring(&self.outbound);
        if ring.writer_closed || ring.reader_closed {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let written = ring.write(bytes);
        if written == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl NonblockingIo for MemoryIo {
    fn close(&mut self) -> io::Result<()> {
        self.shutdown();
        Ok(())
    }
}

impl Drop for MemoryIo {
    fn drop(&mut self) {
        self.shutdown();
    }
}
