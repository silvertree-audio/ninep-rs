use ninep_transport::Error;
use ninep_transport::MemoryIo;
use ninep_transport::NonblockingIo;
use std::io;
use std::io::Read;
use std::io::Write;

#[test]
fn rejects_invalid_capacities() {
    assert_eq!(MemoryIo::pair(0).unwrap_err(), Error::InvalidLimit);
    assert_eq!(
        MemoryIo::pair((isize::MAX as usize) + 1).unwrap_err(),
        Error::InvalidLimit
    );
    assert_eq!(MemoryIo::pair(usize::MAX).unwrap_err(), Error::InvalidLimit);
}

#[test]
fn empty_read_and_full_write_return_would_block() {
    let (mut a, mut b) = MemoryIo::pair(4).unwrap();
    assert_eq!(a.read(&mut []).unwrap(), 0);
    assert_eq!(a.write(&[]).unwrap(), 0);
    a.flush().unwrap();

    let mut buf = [0; 8];
    assert_eq!(
        a.read(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        b.read(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    assert_eq!(a.write(b"abcdef").unwrap(), 4);
    assert_eq!(
        a.write(b"ef").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    // Opposite direction has an independent ring.
    assert_eq!(b.write(b"12345").unwrap(), 4);
    assert_eq!(b.write(b"5").unwrap_err().kind(), io::ErrorKind::WouldBlock);

    assert_eq!(b.read(&mut buf).unwrap(), 4);
    assert_eq!(&buf[..4], b"abcd");
    assert_eq!(a.read(&mut buf).unwrap(), 4);
    assert_eq!(&buf[..4], b"1234");
}

#[test]
fn partial_write_and_read_across_ring_wraparound() {
    let (mut a, mut b) = MemoryIo::pair(8).unwrap();

    assert_eq!(a.write(b"abcdef").unwrap(), 6);
    let mut head = [0; 4];
    assert_eq!(b.read(&mut head).unwrap(), 4);
    assert_eq!(&head, b"abcd");

    // 2 bytes remain ("ef"), 6 bytes free; write wraps past the end of the ring.
    assert_eq!(a.write(b"12345678").unwrap(), 6);
    assert_eq!(a.write(b"9").unwrap_err().kind(), io::ErrorKind::WouldBlock);

    // Read wraps past the end of the ring.
    let mut chunk = [0; 5];
    assert_eq!(b.read(&mut chunk).unwrap(), 5);
    assert_eq!(&chunk, b"ef123");

    let mut tail = [0; 8];
    assert_eq!(b.read(&mut tail).unwrap(), 3);
    assert_eq!(&tail[..3], b"456");
    assert_eq!(
        b.read(&mut tail).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    // Multi-round streaming wraparound across small capacities including 1.
    for capacity in [1usize, 7, 16] {
        let (mut writer, mut reader) = MemoryIo::pair(capacity).unwrap();
        let expected: Vec<u8> = (0..257u32).map(|i| ((i * 37 + 13) & 0xff) as u8).collect();
        let mut sent = 0;
        let mut received = Vec::with_capacity(expected.len());
        let mut scratch = [0; 11];
        while received.len() < expected.len() {
            if sent < expected.len() {
                let end = (sent + 13).min(expected.len());
                match writer.write(&expected[sent..end]) {
                    Ok(n) => {
                        assert!(n > 0 && n <= capacity);
                        sent += n;
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                    Err(err) => panic!("unexpected write error: {err}"),
                }
            }
            match reader.read(&mut scratch) {
                Ok(n) => {
                    assert!(n > 0 && n <= capacity);
                    received.extend_from_slice(&scratch[..n]);
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("unexpected read error: {err}"),
            }
        }
        assert_eq!(received, expected);
    }
}

#[test]
fn peer_close_drains_buffered_bytes_then_eof_and_broken_pipe() {
    let (mut a, mut b) = MemoryIo::pair(16).unwrap();
    assert_eq!(a.write(b"hello").unwrap(), 5);
    a.close().unwrap();

    // Closed endpoint cannot write further.
    assert_eq!(a.write(b"x").unwrap_err().kind(), io::ErrorKind::BrokenPipe);

    // Peer drains all already-written bytes before observing EOF.
    let mut part = [0; 2];
    assert_eq!(b.read(&mut part).unwrap(), 2);
    assert_eq!(&part, b"he");

    let mut rest = [0; 10];
    assert_eq!(b.read(&mut rest).unwrap(), 3);
    assert_eq!(&rest[..3], b"llo");
    assert_eq!(b.read(&mut rest).unwrap(), 0);
    assert_eq!(b.read(&mut rest).unwrap(), 0);

    // Peer writes get BrokenPipe; empty slices still return Ok(0).
    assert_eq!(b.write(b"y").unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(b.write(&[]).unwrap(), 0);
    assert_eq!(b.read(&mut []).unwrap(), 0);
}

#[test]
fn peer_drop_without_close_drains_buffered_bytes_then_eof_and_broken_pipe() {
    let (mut a, mut b) = MemoryIo::pair(16).unwrap();
    assert_eq!(a.write(b"world").unwrap(), 5);
    drop(a);

    let mut part = [0; 2];
    assert_eq!(b.read(&mut part).unwrap(), 2);
    assert_eq!(&part, b"wo");

    let mut rest = [0; 8];
    assert_eq!(b.read(&mut rest).unwrap(), 3);
    assert_eq!(&rest[..3], b"rld");
    assert_eq!(b.read(&mut rest).unwrap(), 0);

    assert_eq!(b.write(b"z").unwrap_err().kind(), io::ErrorKind::BrokenPipe);
}

#[test]
fn close_is_idempotent_and_self_reads_eof_when_empty() {
    let (mut a, mut b) = MemoryIo::pair(8).unwrap();
    assert_eq!(a.write(b"ok").unwrap(), 2);
    a.close().unwrap();
    a.close().unwrap();

    let mut buf = [0; 4];
    assert_eq!(a.read(&mut buf).unwrap(), 0);
    assert_eq!(a.write(b"x").unwrap_err().kind(), io::ErrorKind::BrokenPipe);

    // Second close did not discard peer's buffered bytes.
    assert_eq!(b.read(&mut buf).unwrap(), 2);
    assert_eq!(&buf[..2], b"ok");
    assert_eq!(b.read(&mut buf).unwrap(), 0);
}
