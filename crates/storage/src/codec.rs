use crate::{Error, Record, Result};
use std::io::{Read, Write};

pub const MAX_BODY: usize = 1 << 20;
pub const OVERHEAD: usize = 8;

pub fn encode(record: &Record) -> Result<Vec<u8>> {
    let mut frame = vec![0; 4];
    let mut writer = Limited(&mut frame);
    if let Err(error) = serde_json::to_writer(&mut writer, record) {
        return Err(if error.is_io() {
            Error::Size
        } else {
            error.into()
        });
    }
    let len = (frame.len() - 4) as u32;
    frame[..4].copy_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(&frame[4..]).to_le_bytes());
    Ok(frame)
}

struct Limited<'a>(&'a mut Vec<u8>);

impl Write for Limited<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_BODY + 4 - self.0.len() {
            return Err(std::io::Error::other("record too large"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn decode(mut reader: impl Read) -> Result<Record> {
    let mut word = [0; 4];
    reader.read_exact(&mut word)?;
    let len = u32::from_le_bytes(word) as usize;
    if !(1..=MAX_BODY).contains(&len) {
        return Err(Error::Size);
    }
    let mut body = vec![0; len];
    reader.read_exact(&mut body)?;
    reader.read_exact(&mut word)?;
    if crc32fast::hash(&body) != u32::from_le_bytes(word) {
        return Err(Error::Checksum);
    }
    Ok(serde_json::from_slice(&body)?)
}
