use crate::Error;
use crate::ErrorKind;
use crate::MAX_FRAME;
use crate::Packet;
use crate::Reader;
use crate::Result;
use crate::Writer;
use crate::invalid;
use alloc::vec::Vec;

pub(super) const MAX_WALK: usize = 16;

pub(super) fn input(message: &str) -> Error {
    Error::new(ErrorKind::InvalidInput, message)
}

pub(super) fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| input("encoded length overflow"))
}

pub(super) fn string_size(value: &str) -> Result<usize> {
    if value.len() > u16::MAX as usize || value.as_bytes().contains(&0) {
        return Err(input("invalid protocol string"));
    }
    add(2, value.len())
}

pub(super) fn frame_len(body_len: usize) -> Result<usize> {
    let length = add(body_len, 7)?;
    if length > MAX_FRAME {
        return Err(input("encoded packet exceeds frame bound"));
    }
    Ok(length)
}

pub(super) fn body_writer(length: usize) -> Result<Writer> {
    frame_len(length)?;
    Ok(Writer(Vec::with_capacity(length)))
}

pub(super) fn packet_reader(packet: &Packet) -> Result<Reader<'_>> {
    if packet
        .data
        .len()
        .checked_add(7)
        .is_none_or(|n| n > MAX_FRAME)
    {
        return Err(invalid("typed packet exceeds frame bound"));
    }
    Ok(Reader::new(&packet.data))
}

pub(super) fn finished(reader: &Reader<'_>) -> Result<()> {
    if !reader.rest().is_empty() {
        return Err(invalid("trailing typed record bytes"));
    }
    Ok(())
}
