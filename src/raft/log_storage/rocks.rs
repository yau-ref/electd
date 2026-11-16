use std::io;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use log::{debug, info};
use rocksdb::{DB, Direction, IteratorMode, Options, WriteBatch};

use super::LogStorage;
use crate::types::{Command, Entry, LogIndex, Term};

/// LSM log storage backed by RocksDB
pub struct RocksDbLogStorage<C> {
    db: Arc<DB>,
    log_length: AtomicU64,
    committed_length: LogIndex,

    _command: PhantomData<C>, // to make compiler happy
}

fn key(index: LogIndex) -> [u8; 8] {
    index.to_be_bytes()
}

fn index_from_key(key: &[u8]) -> LogIndex {
    let bytes: [u8; 8] = key.try_into().expect("log keys are 8 bytes long");
    LogIndex::from_be_bytes(bytes)
}

// todo: consider making read methods return Result
impl<C: Command> RocksDbLogStorage<C> {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, rocksdb::Error> {
        let path = path.as_ref();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        // todo: using default column family for now
        let db = DB::open(&opts, path)?;
        let log_length = Self::load_log_length(&db)?;
        info!("opened log at {:?} with {} entries", path, log_length);
        Ok(Self {
            db: Arc::new(db),
            log_length: AtomicU64::new(log_length),
            committed_length: 0,
            _command: PhantomData,
        })
    }

    fn load_log_length(db: &DB) -> Result<LogIndex, rocksdb::Error> {
        // the last key is the index of the last entry
        match db.iterator(IteratorMode::End).next() {
            Some(item) => {
                let (key, _) = item?;
                Ok(index_from_key(&key) + 1)
            }
            None => Ok(0),
        }
    }

    fn decode_entry(bytes: &[u8]) -> Entry<C> {
        // todo: handle err
        serde_json::from_slice(bytes).expect("failed to decode log entry")
    }

    fn entries_range(&self, from_index: LogIndex, to_index: LogIndex) -> Vec<Entry<C>> {
        let to = to_index.min(self.len());
        if from_index >= to {
            return vec![];
        }
        let start = key(from_index);
        self.db
            .iterator(IteratorMode::From(&start, Direction::Forward))
            .take((to - from_index) as usize)
            .map(|item| {
                // todo: handle err
                let (_, value) = item.expect("failed to read log entry");
                Self::decode_entry(&value)
            })
            .collect()
    }
}

impl<C: Command> LogStorage<C> for RocksDbLogStorage<C> {
    fn append(&self, entry: Entry<C>) -> LogIndex {
        let index = self.len();
        // todo: handle err
        // todo: for now json is fine but pick the better format later
        let value = serde_json::to_vec(&entry).expect("failed to encode log entry");
        self.db
            .put(key(index), value)
            .expect("failed to write log entry");
        self.log_length.store(index + 1, Ordering::Relaxed);
        index + 1
    }

    fn truncate(&mut self, len: LogIndex) {
        let old_len = self.len();
        if len >= old_len {
            return;
        }
        let mut batch = WriteBatch::default();
        batch.delete_range(key(len), key(old_len)); // end is exclusive
        // todo: handle err
        self.db.write(batch).expect("failed to truncate log");
        // todo: double check that Relaxed is enough
        self.log_length.store(len, Ordering::Relaxed);
    }

    fn entry(&self, index: LogIndex) -> Option<Entry<C>> {
        if index >= self.len() {
            return None;
        }
        // todo: handle err
        let value = self.db.get(key(index)).expect("failed to read log entry")?;
        Some(Self::decode_entry(&value))
    }

    fn entries(&self, from_index: LogIndex) -> Vec<Entry<C>> {
        self.entries_range(from_index, LogIndex::MAX)
    }

    fn len(&self) -> LogIndex {
        self.log_length.load(Ordering::Relaxed)
    }

    fn term(&self, index: LogIndex) -> Option<Term> {
        self.entry(index).map(|entry| entry.term)
    }

    fn commit(&mut self, length: LogIndex) -> Vec<Entry<C>> {
        let old_committed = self.committed_length;
        self.committed_length = old_committed.max(length);
        self.entries_range(old_committed, self.committed_length)
    }

    fn committed(&self) -> LogIndex {
        self.committed_length
    }

    async fn persist(&self) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        // todo: need better error handling, this is basically yolo for now
        tokio::task::spawn_blocking(move || db.flush_wal(true))
            .await
            .map_err(io::Error::other)? // the task panicked or was cancelled
            .map_err(io::Error::other)?; // rocksdb failed to sync
        debug!("Persisted");
        Ok(())
    }
}
