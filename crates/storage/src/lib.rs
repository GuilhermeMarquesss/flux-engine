#![forbid(unsafe_code)]

mod codec;
mod recovery;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct Event {
    pub event_id: Uuid,
    pub timestamp: i64,
    pub schema_version: u32,
    pub payload: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct Record {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
    #[serde(flatten)]
    pub event: Event,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid topic")]
    Topic,
    #[error("record length outside allowed bounds or exceeds segment capacity")]
    Size,
    #[error("CRC32 mismatch")]
    Checksum,
    #[error("record does not match partition index")]
    Identity,
    #[error("offset out of bounds")]
    Offset,
    #[error("writer requires recovery after an I/O failure")]
    Unavailable,
    #[error("partition is already in use")]
    Busy,
    #[error("invalid segment sequence or directory contents")]
    Layout,
    #[error("corrupt segment {base} at byte {position}: {source}")]
    Corrupt {
        base: u64,
        position: u64,
        #[source]
        source: Box<Error>,
    },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

struct Location {
    base: u64,
    position: u64,
}

pub struct Partition {
    dir: PathBuf,
    topic: String,
    partition: u32,
    capacity: u64,
    index: Vec<Location>,
    active: Option<File>,
    base: u64,
    used: u64,
    _lock: File,
}

fn segment(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

impl Partition {
    /// Creates a new partition directory under an existing trusted parent.
    /// Existing paths are always refused.
    pub fn create(dir: &Path, topic: &str, partition: u32, capacity: u64) -> Result<Self> {
        Self::validate(topic, capacity)?;
        fs::create_dir(dir)?;
        let mut log = Self::acquire(dir, topic, partition, capacity)?;
        log.active = Some(File::create_new(segment(&log.dir, 0))?);
        Ok(log)
    }

    fn validate(topic: &str, capacity: u64) -> Result<()> {
        if !(1..=128).contains(&topic.len())
            || !topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(Error::Topic);
        }
        if capacity <= codec::OVERHEAD as u64 {
            return Err(Error::Size);
        }
        Ok(())
    }

    fn acquire(dir: &Path, topic: &str, partition: u32, capacity: u64) -> Result<Self> {
        let dir = dir.canonicalize()?;
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(".lock"))?;
        lock.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => Error::Busy,
            std::fs::TryLockError::Error(e) => Error::Io(e),
        })?;
        Ok(Self {
            active: None,
            _lock: lock,
            dir,
            topic: topic.into(),
            partition,
            capacity,
            index: Vec::new(),
            base: 0,
            used: 0,
        })
    }

    /// Returns the assigned offset only after syncing the segment.
    pub fn append(&mut self, event: Event) -> Result<u64> {
        let offset = self.index.len() as u64;
        let frame = codec::encode(&Record {
            topic: self.topic.clone(),
            partition: self.partition,
            offset,
            event,
        })?;
        let size = frame.len() as u64;
        if size > self.capacity {
            return Err(Error::Size);
        }

        // Any I/O error leaves the writer disabled until recovery.
        let mut file = self.active.take().ok_or(Error::Unavailable)?;
        if size > self.capacity - self.used {
            file = File::create_new(segment(&self.dir, offset))?;
            self.base = offset;
            self.used = 0;
        }
        file.write_all(&frame)?;
        file.sync_all()?;
        self.index.push(Location {
            base: self.base,
            position: self.used,
        });
        self.used += size;
        self.active = Some(file);
        Ok(offset)
    }

    pub fn next_offset(&self) -> u64 {
        self.index.len() as u64
    }

    pub fn read(&self, offset: u64) -> Result<Record> {
        let loc = self
            .index
            .get(usize::try_from(offset).map_err(|_| Error::Offset)?)
            .ok_or(Error::Offset)?;
        let mut file = File::open(segment(&self.dir, loc.base))?;
        file.seek(SeekFrom::Start(loc.position))?;
        let record = codec::decode(file)?;
        if record.offset != offset
            || record.topic != self.topic
            || record.partition != self.partition
        {
            return Err(Error::Identity);
        }
        Ok(record)
    }
}
