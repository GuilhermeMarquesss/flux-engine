use super::{Command, Error, Record};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};
use tokio::sync::{mpsc::WeakSender, oneshot};

pub(super) const MAX_LAG: u64 = 256;
pub(super) type Progress = Arc<AtomicU64>;

pub(super) struct Consumer {
    db: Connection,
    next: Progress,
}

impl Consumer {
    pub(super) fn open(path: &Path, topic: &str, id: u32, end: u64) -> Result<Self, Error> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_millis(500))?;
        db.execute_batch(
            "
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS sink (
                event_id TEXT PRIMARY KEY, topic TEXT NOT NULL, partition_id INTEGER NOT NULL,
                position INTEGER NOT NULL, timestamp_ms INTEGER NOT NULL,
                schema_version INTEGER NOT NULL, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS checkpoints (
                topic TEXT NOT NULL, partition_id INTEGER NOT NULL, next_offset INTEGER NOT NULL,
                PRIMARY KEY(topic,partition_id));
            CREATE TABLE IF NOT EXISTS dead_letters (
                topic TEXT NOT NULL, partition_id INTEGER NOT NULL, position INTEGER NOT NULL,
                event_id TEXT NOT NULL, timestamp_ms INTEGER NOT NULL,
                schema_version INTEGER NOT NULL, payload TEXT NOT NULL, reason TEXT NOT NULL,
                PRIMARY KEY(topic,partition_id,position));",
        )?;
        let offset: i64 = db
            .query_row(
                "SELECT next_offset FROM checkpoints WHERE topic=? AND partition_id=?",
                params![topic, id],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let offset = u64::try_from(offset).map_err(|_| Error::Checkpoint)?;
        if offset > end {
            return Err(Error::Checkpoint);
        }
        Ok(Self {
            db,
            next: Arc::new(AtomicU64::new(offset)),
        })
    }

    pub(super) fn progress(&self) -> Progress {
        self.next.clone()
    }

    // Each statement commits independently. A crash before checkpointing
    // replays the same event, so both terminal writes must be idempotent.
    fn deliver(&self, r: &Record) -> rusqlite::Result<()> {
        let next = r.offset + 1;
        let checkpoint = i64::try_from(next)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let position = checkpoint - 1;
        let e = &r.event;
        let key = e.event_id.to_string();
        let inserted=self.db.execute(
            "INSERT INTO sink(event_id,topic,partition_id,position,timestamp_ms,schema_version,payload)
             VALUES(?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING",
            params![key,r.topic,r.partition,position,e.timestamp,e.schema_version,e.payload])?;
        if inserted == 0 {
            let same: bool = self.db.query_row(
                "SELECT topic=? AND schema_version=? AND payload=? FROM sink WHERE event_id=?",
                params![r.topic, e.schema_version, e.payload, key],
                |row| row.get(0),
            )?;
            if !same {
                self.db.execute(
                    "INSERT INTO dead_letters(topic,partition_id,position,event_id,timestamp_ms,schema_version,payload,reason)
                     VALUES(?,?,?,?,?,?,?,'event_id conflict') ON CONFLICT(topic,partition_id,position) DO NOTHING",
                    params![r.topic,r.partition,position,key,e.timestamp,e.schema_version,e.payload])?;
                tracing::warn!(topic=%r.topic,partition=r.partition,offset=r.offset,"conflicting event ID quarantined");
            }
        }
        self.db.execute(
            "INSERT INTO checkpoints(topic,partition_id,next_offset) VALUES(?,?,?)
             ON CONFLICT(topic,partition_id) DO UPDATE SET next_offset=excluded.next_offset",
            params![r.topic, r.partition, checkpoint],
        )?;
        self.next.store(next, Ordering::Release);
        Ok(())
    }

    pub(super) fn run(self, source: WeakSender<Command>) {
        let mut delay = Duration::from_millis(25);
        while let Some(tx) = source.upgrade() {
            let offset = self.next.load(Ordering::Acquire);
            let (reply, rx) = oneshot::channel();
            if tx.blocking_send(Command::Read(offset, 1, reply)).is_err() {
                break;
            }
            drop(tx);
            let result = match rx.blocking_recv() {
                Err(_) => break,
                Ok(Err(e)) => Err(Error::Storage(e)),
                Ok(Ok(mut rows)) => match rows.pop() {
                    None => {
                        thread::park_timeout(Duration::from_millis(250));
                        continue;
                    }
                    Some(record) => self.deliver(&record).map_err(Error::Database),
                },
            };
            if let Err(error) = result {
                tracing::error!(%error,offset,delay_ms=delay.as_millis() as u64,"consumer retry");
                thread::sleep(delay);
                delay = (delay * 2).min(Duration::from_secs(2));
            } else {
                delay = Duration::from_millis(25);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Engine, Event, MAX_LAG};
    use std::time::Instant;

    fn event(n: u64) -> Event {
        Event {
            event_id: uuid::Uuid::from_u128(n as u128 + 1),
            timestamp: 123,
            schema_version: 1,
            payload: format!("order-{n}"),
        }
    }

    fn count(db: &Connection, sql: &str) -> u64 {
        db.query_row(sql, [], |row| row.get::<_, i64>(0))
            .unwrap()
            .try_into()
            .unwrap()
    }

    #[test]
    fn restart_between_sink_and_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let r = Record {
            topic: "orders".into(),
            partition: 0,
            offset: 0,
            event: event(0),
        };
        let c = Consumer::open(&path, "orders", 0, 1).unwrap();
        c.db.execute_batch("CREATE TEMP TRIGGER fail BEFORE INSERT ON checkpoints BEGIN SELECT RAISE(FAIL,'stop'); END;").unwrap();
        assert!(c.deliver(&r).is_err());
        assert_eq!(count(&c.db, "SELECT count(*) FROM sink"), 1);
        drop(c);
        let c = Consumer::open(&path, "orders", 0, 1).unwrap();
        assert_eq!(c.next.load(Ordering::Acquire), 0);
        c.deliver(&r).unwrap();
        assert_eq!(count(&c.db, "SELECT count(*) FROM sink"), 1);
        assert_eq!(count(&c.db, "SELECT next_offset FROM checkpoints"), 1);
        assert!(matches!(
            Consumer::open(&path, "orders", 0, 0),
            Err(Error::Checkpoint)
        ));
    }

    #[test]
    fn conflict_requires_durable_dead_letter() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let c = Consumer::open(&path, "orders", 0, 3).unwrap();
        let mut r = Record {
            topic: "orders".into(),
            partition: 0,
            offset: 0,
            event: event(0),
        };
        c.deliver(&r).unwrap();
        r.offset = 1;
        r.event.timestamp += 1;
        c.deliver(&r).unwrap();
        r.offset = 2;
        r.event.payload = "conflict".into();
        c.db.execute_batch("CREATE TEMP TRIGGER fail BEFORE INSERT ON dead_letters BEGIN SELECT RAISE(FAIL,'stop'); END;").unwrap();
        assert!(c.deliver(&r).is_err());
        assert_eq!(count(&c.db, "SELECT next_offset FROM checkpoints"), 2);
        c.db.execute_batch("DROP TRIGGER fail").unwrap();
        c.deliver(&r).unwrap();
        assert_eq!(count(&c.db, "SELECT count(*) FROM sink"), 1);
        assert_eq!(
            count(
                &c.db,
                "SELECT count(*) FROM dead_letters WHERE position=2 AND payload='conflict'"
            ),
            1
        );
        drop(c);
        assert_eq!(
            Consumer::open(&path, "orders", 0, 3)
                .unwrap()
                .next
                .load(Ordering::Acquire),
            3
        );
    }

    #[tokio::test]
    async fn stalled_sink_bounds_lag_and_retries_in_order() {
        let root = tempfile::tempdir().unwrap();
        let (engine, workers) = Engine::start(root.path(), &["orders"], 2 << 20).unwrap();
        let db = Connection::open(root.path().join("consumer.sqlite3")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER stall BEFORE INSERT ON sink BEGIN SELECT RAISE(FAIL,'stall'); END;",
        )
        .unwrap();
        for i in 0..MAX_LAG {
            assert_eq!(
                engine
                    .append("orders", "123456789", event(i))
                    .await
                    .unwrap(),
                (2, i)
            );
        }
        assert!(matches!(
            engine.append("orders", "123456789", event(MAX_LAG)).await,
            Err(Error::Full)
        ));
        assert_eq!(count(&db, "SELECT count(*) FROM checkpoints"), 0);
        db.execute_batch("DROP TRIGGER stall").unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while count(&db, "SELECT coalesce(max(next_offset),0) FROM checkpoints") < MAX_LAG {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            count(&db, "SELECT count(*) FROM sink WHERE rowid=position+1"),
            MAX_LAG
        );
        assert_eq!(
            engine
                .append("orders", "123456789", event(MAX_LAG))
                .await
                .unwrap(),
            (2, MAX_LAG)
        );
        drop(engine);
        workers.join().unwrap();
        let (engine, workers) = Engine::start(root.path(), &["orders"], 2 << 20).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while count(&db, "SELECT next_offset FROM checkpoints") != MAX_LAG + 1 {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(count(&db, "SELECT count(*) FROM sink"), MAX_LAG + 1);
        drop(engine);
        workers.join().unwrap();
    }
}
