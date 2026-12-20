use super::*;
use std::io::{ErrorKind, Read};

impl Partition {
    /// Rebuild the index under an exclusive lock. Only an incomplete final
    /// frame in the last segment may be discarded.
    pub fn open(dir: &Path, topic: &str, partition: u32, capacity: u64) -> Result<Self> {
        Self::validate(topic, capacity)?;
        let mut log = Self::acquire(dir, topic, partition, capacity)?;
        let mut bases = Vec::new();
        for item in fs::read_dir(&log.dir)? {
            let entry = item?;
            if !entry.file_type()?.is_file() {
                return Err(Error::Layout);
            }
            if entry.file_name() == ".lock" {
                continue;
            }
            let path = entry.path();
            let base = path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or(Error::Layout)?;
            if path != segment(&log.dir, base) {
                return Err(Error::Layout);
            }
            bases.push(base);
        }
        bases.sort_unstable();
        let last = *bases.last().ok_or(Error::Layout)?;
        for base in bases {
            if base != log.index.len() as u64 {
                return Err(Error::Layout);
            }
            log.scan(base, base == last)?;
        }
        Ok(log)
    }

    fn scan(&mut self, base: u64, last: bool) -> Result<()> {
        let mut file = File::options()
            .read(true)
            .write(last)
            .open(segment(&self.dir, base))?;
        let len = file.metadata()?.len();
        if len > self.capacity {
            return Err(Error::Size);
        }
        if len == 0 && !last {
            return Err(Error::Layout);
        }
        let mut position = 0;
        while position < len {
            let result = codec::decode(&mut file).and_then(|r| {
                if r.topic != self.topic
                    || r.partition != self.partition
                    || r.offset != self.index.len() as u64
                {
                    return Err(Error::Identity);
                }
                Ok(())
            });
            if let Err(source) = result {
                if let Error::Io(ref e) = source {
                    if e.kind() != ErrorKind::UnexpectedEof {
                        return Err(source);
                    }
                    if last && incomplete(&mut file, position, len)? {
                        file.set_len(position)?;
                        file.sync_all()?;
                        file.seek(SeekFrom::Start(position))?;
                        break;
                    }
                }
                return Err(Error::Corrupt {
                    base,
                    position,
                    source: Box::new(source),
                });
            }
            self.index.push(Location { base, position });
            position = file.stream_position()?;
        }
        if last {
            self.active = Some(file);
            self.base = base;
            self.used = position;
        }
        Ok(())
    }
}

// A damaged length can also cause EOF. Never discard a complete JSON
// object followed by a checksum or another frame on that evidence alone.
fn incomplete(file: &mut File, start: u64, end: u64) -> Result<bool> {
    let remaining = end - start;
    if remaining < 4 {
        return Ok(true);
    }
    file.seek(SeekFrom::Start(start))?;
    let mut header = [0; 4];
    file.read_exact(&mut header)?;
    let n = u32::from_le_bytes(header) as usize;
    if n > codec::MAX_BODY || remaining >= n as u64 + 8 {
        return Ok(false);
    }
    let mut bytes = vec![0; remaining as usize - 4];
    file.read_exact(&mut bytes)?;
    let mut stream = serde_json::Deserializer::from_slice(&bytes).into_iter::<Record>();
    Ok(match stream.next() {
        None => bytes.is_empty(),
        Some(Err(e)) => e.is_eof() && bytes.len() < n,
        Some(Ok(_)) => {
            stream.byte_offset() == n
                && crc32fast::hash(&bytes[..n])
                    .to_le_bytes()
                    .starts_with(&bytes[n..])
        }
    })
}
