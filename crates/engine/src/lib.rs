#![forbid(unsafe_code)]

mod consumer;
use consumer::{Consumer, MAX_LAG, Progress};
use flux_storage::{Error as StorageError, Partition};
pub use flux_storage::{Event, Record};
use std::sync::atomic::Ordering;
use std::{collections::HashMap, fs, path::Path, thread};
use tokio::sync::{mpsc, oneshot};

pub const PARTITIONS: u32 = 4;
const QUEUE: usize = 32;
type Reply<T> = oneshot::Sender<Result<T, StorageError>>;
type Sender = mpsc::Sender<Command>;

enum Command {
    Append(Event, Reply<Option<u64>>),
    Read(u64, u32, Reply<Vec<Record>>),
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid topic, key or range")]
    Invalid,
    #[error("unknown topic")]
    Unknown,
    #[error("queue full")]
    Full,
    #[error("worker offline")]
    Offline,
    #[error("consumer checkpoint outside log bounds")]
    Checkpoint,
    #[error(transparent)]
    Database(#[from] rusqlite::Error),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[derive(Clone)]
pub struct Engine(HashMap<String, Vec<Sender>>);
pub struct Workers(Vec<thread::JoinHandle<()>>);

impl Workers {
    /// Drop all Engine handles first. The workers finish queued requests before exiting.
    pub fn join(self) -> Result<(), Error> {
        let mut failed = false;
        for worker in self.0 {
            failed |= worker.join().is_err();
        }
        if failed { Err(Error::Offline) } else { Ok(()) }
    }
}

fn valid(topic: &str) -> bool {
    (1..=128).contains(&topic.len())
        && topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

impl Engine {
    /// Blocking startup. Validate and recover all configured topics before serving.
    pub fn start(root: &Path, topics: &[&str], capacity: u64) -> Result<(Self, Workers), Error> {
        if !(1..=8).contains(&topics.len())
            || topics
                .iter()
                .enumerate()
                .any(|(i, t)| !valid(t) || topics[..i].contains(t))
        {
            return Err(Error::Invalid);
        }
        fs::create_dir_all(root)?;
        let mut routes = HashMap::new();
        let mut workers = Vec::new();
        for &topic in topics {
            let mut channels = Vec::new();
            let mut topic_dir = root.to_owned();
            // Hex avoids case collisions and reserved Windows filenames.
            for chunk in topic.as_bytes().chunks(64) {
                let name = chunk
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<Vec<_>>()
                    .join("");
                topic_dir.push(format!("t-{name}"));
            }
            fs::create_dir_all(&topic_dir)?;
            for id in 0..PARTITIONS {
                let dir = topic_dir.join(format!("p{id}"));
                let log = if dir.try_exists()? {
                    Partition::open(&dir, topic, id, capacity)?
                } else {
                    Partition::create(&dir, topic, id, capacity)?
                };
                let (tx, rx) = mpsc::channel(QUEUE);
                let consumer =
                    Consumer::open(&root.join("consumer.sqlite3"), topic, id, log.next_offset())?;
                let progress = consumer.progress();
                let source = tx.downgrade();
                let handle = thread::Builder::new()
                    .name(format!("consumer-{topic}-{id}"))
                    .spawn(move || consumer.run(source))?;
                let wake = handle.thread().clone();
                workers.push(handle);
                workers.push(
                    thread::Builder::new()
                        .name(format!("writer-{id}"))
                        .spawn(move || serve(log, rx, progress, wake))?,
                );
                channels.push(tx);
            }
            routes.insert(topic.to_owned(), channels);
        }
        Ok((Self(routes), Workers(workers)))
    }

    fn channel(&self, topic: &str, id: u32) -> Result<&Sender, Error> {
        if !valid(topic) {
            return Err(Error::Invalid);
        }
        self.0
            .get(topic)
            .ok_or(Error::Unknown)?
            .get(id as usize)
            .ok_or(Error::Invalid)
    }

    pub async fn append(&self, topic: &str, key: &str, event: Event) -> Result<(u32, u64), Error> {
        if !(1..=256).contains(&key.len()) {
            return Err(Error::Invalid);
        }
        let id = crc32fast::hash(key.as_bytes()) % PARTITIONS;
        let offset = request(self.channel(topic, id)?, |reply| {
            Command::Append(event, reply)
        })
        .await?;
        Ok((id, offset.ok_or(Error::Full)?))
    }

    pub async fn read(
        &self,
        topic: &str,
        id: u32,
        from: u64,
        limit: u32,
    ) -> Result<Vec<Record>, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid);
        }
        request(self.channel(topic, id)?, |reply| {
            Command::Read(from, limit, reply)
        })
        .await
    }
}

async fn request<T>(tx: &Sender, command: impl FnOnce(Reply<T>) -> Command) -> Result<T, Error> {
    let (reply, rx) = oneshot::channel();
    tx.try_send(command(reply)).map_err(|e| match e {
        mpsc::error::TrySendError::Full(_) => Error::Full,
        mpsc::error::TrySendError::Closed(_) => Error::Offline,
    })?;
    match rx.await.map_err(|_| Error::Offline)? {
        Ok(value) => Ok(value),
        Err(StorageError::Offset) => Err(Error::Invalid),
        Err(e) => Err(Error::Storage(e)),
    }
}

fn serve(
    mut log: Partition,
    mut rx: mpsc::Receiver<Command>,
    progress: Progress,
    wake: thread::Thread,
) {
    while let Some(cmd) = rx.blocking_recv() {
        match cmd {
            Command::Append(event, reply) => {
                let result = if log
                    .next_offset()
                    .saturating_sub(progress.load(Ordering::Acquire))
                    >= MAX_LAG
                {
                    Ok(None)
                } else {
                    log.append(event).map(Some)
                };
                wake.unpark();
                let _ = reply.send(result);
            }
            Command::Read(from, limit, reply) => {
                let _ = reply.send(page(&log, from, limit));
            }
        }
    }
}

fn page(log: &Partition, from: u64, limit: u32) -> Result<Vec<Record>, StorageError> {
    if from > log.next_offset() {
        return Err(StorageError::Offset);
    }
    let mut rows = Vec::new();
    let mut bytes = 0;
    for offset in from..log.next_offset().min(from.saturating_add(limit.into())) {
        let row = log.read(offset)?;
        bytes += row.event.payload.len();
        rows.push(row);
        if bytes >= 1024 * 1024 {
            break;
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn full_queue_rejects_immediately() {
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(Command::Read(0, 1, oneshot::channel().0))
            .unwrap();
        assert!(matches!(
            request(&tx, |r| Command::Read(0, 1, r)).await,
            Err(Error::Full)
        ));
    }
}
