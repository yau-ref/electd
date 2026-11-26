use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;

use log::{debug, info};
use rocksdb::{
    ColumnFamily, DB, DBPinnableSlice, DEFAULT_COLUMN_FAMILY_NAME, IteratorMode, Options,
    ReadOptions, WriteBatch,
};
use serde::Deserialize;

use super::{LogStorage, LogStorageError, PersistFuture};
use crate::types::{Command, Entry, LogIndex, PersistentState, Term};

const LOG_CF: &str = DEFAULT_COLUMN_FAMILY_NAME; // for log
const META_CF: &str = "meta"; // for extra info
const PERSISTENT_STATE_KEY: &[u8] = b"persistent_state"; // vote and term

/// LSM log storage backed by RocksDB
pub struct RocksDbLogStorage<C> {
    db: Arc<DB>,
    log_length: LogIndex,
    committed_length: LogIndex,
    persistent_state: PersistentState,
    dirty: bool,
    _command: PhantomData<C>, // to make compiler happy
}

fn key(index: LogIndex) -> [u8; 8] {
    index.to_be_bytes()
}

fn meta_cf(db: &DB) -> &ColumnFamily {
    db.cf_handle(META_CF)
        .expect("meta column family is created on open")
}

fn index_from_key(key: &[u8]) -> Result<LogIndex, LogStorageError> {
    // log keys are 8 bytes long, any other length means broken data
    let bytes: [u8; 8] = key
        .try_into()
        .map_err(|_| LogStorageError::InvalidKey { key: key.to_vec() })?;
    Ok(LogIndex::from_be_bytes(bytes))
}

impl<C: Command> RocksDbLogStorage<C> {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LogStorageError> {
        let path = path.as_ref();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let db = DB::open_cf(&opts, path, [LOG_CF, META_CF])
            .map_err(|err| LogStorageError::Backend(err.into()))?;
        let log_length = Self::load_log_length(&db)?;
        let persistent_state = Self::load_persistent_state(&db)?;
        info!(
            "opened log at {:?} with {} entries, {:?}",
            path, log_length, persistent_state
        );
        Ok(Self {
            db: Arc::new(db),
            log_length,
            committed_length: 0,
            persistent_state,
            dirty: false,
            _command: PhantomData,
        })
    }

    fn load_persistent_state(db: &DB) -> Result<PersistentState, LogStorageError> {
        let state = match db
            .get_pinned_cf(meta_cf(db), PERSISTENT_STATE_KEY)
            .map_err(|err| LogStorageError::Backend(err.into()))?
        {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map_err(|err| LogStorageError::DecodeState(err.into()))?,
            None => PersistentState::default(),
        };
        Ok(state)
    }

    fn load_log_length(db: &DB) -> Result<LogIndex, LogStorageError> {
        // the last key is the index of the last entry
        match db.iterator(IteratorMode::End).next() {
            Some(item) => {
                let (key, _) = item.map_err(|err| LogStorageError::Backend(err.into()))?;
                // with LogIndex::MAX as the last index, the length does not fit in LogIndex
                index_from_key(&key)?
                    .checked_add(1)
                    .ok_or_else(|| LogStorageError::InvalidKey { key: key.to_vec() })
            }
            None => Ok(0),
        }
    }

    fn decode_entry(index: LogIndex, bytes: &[u8]) -> Result<Entry<C>, LogStorageError> {
        serde_json::from_slice(bytes).map_err(|err| LogStorageError::DecodeEntry {
            index,
            cause: err.into(),
        })
    }

    /// Raw encoded entry at `index`, without copying it out of RocksDB.
    /// None if `index` is past the end of the log.
    fn entry_bytes(&self, index: LogIndex) -> Result<Option<DBPinnableSlice<'_>>, LogStorageError> {
        if index >= self.len() {
            return Ok(None);
        }
        let bytes = self
            .db
            .get_pinned(key(index))
            .map_err(|err| LogStorageError::Backend(err.into()))?;

        match bytes {
            Some(bytes) => Ok(Some(bytes)),
            None => Err(LogStorageError::MissingEntry { index }),
        }
    }

    fn entries_range(
        &self,
        from_index: LogIndex,
        to_index: LogIndex,
    ) -> Result<Vec<Entry<C>>, LogStorageError> {
        let to = to_index.min(self.len());
        if from_index >= to {
            return Ok(vec![]);
        }

        let mut opts = ReadOptions::default();
        opts.set_iterate_upper_bound(key(to));

        let mut iter = self.db.raw_iterator_opt(opts);
        iter.seek(key(from_index));

        let mut entries = Vec::with_capacity((to - from_index) as usize);
        // keys come in order, so each key must be the next index: a different key means a gap
        let mut index = from_index;
        while let Some((key, value)) = iter.item() {
            if index_from_key(key)? != index {
                return Err(LogStorageError::MissingEntry { index });
            }
            entries.push(Self::decode_entry(index, value)?);
            index += 1;
            iter.next();
        }
        // the iterator stops on a read error too, this tells the two cases apart
        iter.status()
            .map_err(|err| LogStorageError::Backend(err.into()))?;
        // the iterator ended early: the entries at the end of the range are missing
        if index < to {
            return Err(LogStorageError::MissingEntry { index });
        }
        Ok(entries)
    }

    async fn sync_wal(db: Arc<DB>) -> Result<(), LogStorageError> {
        tokio::task::spawn_blocking(move || db.flush_wal(true))
            .await
            // the task panicked or was cancelled
            .map_err(|err| LogStorageError::Backend(err.into()))?
            // rocksdb failed to sync
            .map_err(|err| LogStorageError::Backend(err.into()))?;
        debug!("Persisted");
        Ok(())
    }
}

impl<C: Command> LogStorage<C> for RocksDbLogStorage<C> {
    fn append(&mut self, entry: Entry<C>) -> Result<LogIndex, LogStorageError> {
        let index = self.len();
        // todo: for now json is fine but pick the better format later
        let value = serde_json::to_vec(&entry).map_err(|err| LogStorageError::EncodeEntry {
            index,
            cause: err.into(),
        })?;
        self.db
            .put(key(index), value)
            .map_err(|err| LogStorageError::Backend(err.into()))?;
        self.log_length = index + 1;
        self.dirty = true;
        Ok(index + 1)
    }

    fn truncate(&mut self, len: LogIndex) -> Result<(), LogStorageError> {
        let old_len = self.len();
        if len >= old_len {
            return Ok(());
        }
        let mut batch = WriteBatch::default();
        batch.delete_range(key(len), key(old_len)); // end is exclusive
        self.db
            .write(batch)
            .map_err(|err| LogStorageError::Backend(err.into()))?;
        self.log_length = len;
        self.dirty = true;
        Ok(())
    }

    fn entry(&self, index: LogIndex) -> Result<Option<Entry<C>>, LogStorageError> {
        // Option<Result<..>> -> Result<Option<..>>
        self.entry_bytes(index)?
            .map(|bytes| Self::decode_entry(index, &bytes))
            .transpose()
    }

    // todo: entries are usually fetched for log replication, and log replication implies encoding entries
    // for sending them to other nodes. So we get raw data from rocks - decode it and then encode again for sending.
    // Maybe we can skip serde and just make this method return bytes
    fn entries(&self, from_index: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError> {
        self.entries_range(from_index, LogIndex::MAX)
    }

    fn len(&self) -> LogIndex {
        self.log_length
    }

    fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError> {
        // a broken entry must be an error: as None it would look like a term mismatch,
        // and a follower would truncate its log because of it
        self.entry_bytes(index)?
            .map(|bytes| {
                serde_json::from_slice::<EntryTerm>(&bytes)
                    .map(|entry| entry.term)
                    .map_err(|err| LogStorageError::DecodeEntry {
                        index,
                        cause: err.into(),
                    })
            })
            .transpose()
    }

    fn commit(&mut self, length: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError> {
        let new_committed = self.committed_length.max(length);
        // read first, so a failed read does not move the commit index
        let entries = self.entries_range(self.committed_length, new_committed)?;
        self.committed_length = new_committed;
        Ok(entries)
    }

    fn committed(&self) -> LogIndex {
        self.committed_length
    }

    fn persistent_state(&self) -> &PersistentState {
        &self.persistent_state
    }

    fn set_persistent_state(&mut self, state: PersistentState) -> Result<(), LogStorageError> {
        let value =
            serde_json::to_vec(&state).map_err(|err| LogStorageError::EncodeState(err.into()))?;
        self.db
            .put_cf(meta_cf(&self.db), PERSISTENT_STATE_KEY, value)
            .map_err(|err| LogStorageError::Backend(err.into()))?;
        self.persistent_state = state;
        self.dirty = true;
        Ok(())
    }

    fn persist(&mut self) -> PersistFuture<'_> {
        // nothing was written after the last sync, so there is nothing to sync
        if !self.dirty {
            return Box::pin(std::future::ready(Ok(())));
        }
        let db = Arc::clone(&self.db);
        let dirty = &mut self.dirty;
        Box::pin(async move {
            Self::sync_wal(db).await?;
            *dirty = false;
            Ok(())
        })
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct EntryTerm {
    pub term: Term,
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::{PERSISTENT_STATE_KEY, key, meta_cf};
    use crate::kv::KvCommand;
    use crate::raft::log_storage::{LogStorage, LogStorageError, RocksDbLogStorage};
    use crate::raft::test_utils::set_entry;
    use crate::types::{Entry, PersistentState};

    /// `count` entries, entry `i` has term `i`.
    fn test_entries(count: u32) -> Vec<Entry<KvCommand>> {
        (1..=count)
            .map(|i| set_entry(i, &format!("key{}", i), &i.to_string()))
            .collect()
    }

    fn open(dir: &TempDir) -> Result<RocksDbLogStorage<KvCommand>, LogStorageError> {
        RocksDbLogStorage::open(dir.path())
    }

    fn append_all(
        storage: &mut RocksDbLogStorage<KvCommand>,
        entries: &[Entry<KvCommand>],
    ) -> Result<(), LogStorageError> {
        for entry in entries {
            storage.append(entry.clone())?;
        }
        Ok(())
    }

    #[test]
    fn reads_appended_entries() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        let entries = test_entries(3);

        assert_eq!(storage.append(entries[0].clone())?, 1);
        append_all(&mut storage, &entries[1..])?;

        assert_eq!(storage.len(), 3);
        assert_eq!(storage.entry(1)?, Some(entries[1].clone()));
        assert_eq!(storage.entry(3)?, None);
        assert_eq!(storage.term(2)?, Some(3));
        assert_eq!(storage.entries(1)?, entries[1..].to_vec());
        assert!(storage.entries(3)?.is_empty());
        Ok(())
    }

    #[test]
    fn truncate_removes_entries_after_len() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        let entries = test_entries(5);
        append_all(&mut storage, &entries)?;

        storage.truncate(3)?;

        assert_eq!(storage.len(), 3);
        assert_eq!(storage.entry(3)?, None);
        assert_eq!(storage.entries(0)?, entries[..3].to_vec());
        Ok(())
    }

    #[test]
    fn append_after_truncate_overwrites_old_entries() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        append_all(&mut storage, &test_entries(5))?;
        let new_entry = set_entry(7, "new", "7");

        storage.truncate(2)?;
        storage.append(new_entry.clone())?;

        assert_eq!(storage.len(), 3);
        assert_eq!(storage.entries(2)?, vec![new_entry]);
        Ok(())
    }

    #[tokio::test]
    async fn log_survives_reopen() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let entries = test_entries(5);
        {
            let mut storage = open(&dir)?;
            append_all(&mut storage, &entries)?;
            storage.truncate(4)?;
            storage.commit(2)?;
            storage.persist().await?;
            // dropped here: RocksDB locks the directory while it is open
        }

        let storage = open(&dir)?;

        assert_eq!(storage.len(), 4);
        assert_eq!(storage.entries(0)?, entries[..4].to_vec());
        // commit length is not stored
        assert_eq!(storage.committed(), 0);
        Ok(())
    }

    #[test]
    fn commit_returns_newly_committed_entries() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        let entries = test_entries(5);
        append_all(&mut storage, &entries)?;

        assert_eq!(storage.commit(2)?, entries[..2].to_vec());
        assert_eq!(storage.commit(4)?, entries[2..4].to_vec());
        assert!(storage.commit(3)?.is_empty());
        assert_eq!(storage.committed(), 4);
        Ok(())
    }

    #[test]
    fn broken_entry_is_an_error_not_a_missing_entry() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        append_all(&mut storage, &test_entries(3))?;
        // overwrite entry 1 with bytes that are not a valid entry
        storage.db.put(key(1), b"not an entry").unwrap();

        assert!(
            matches!(
                storage.term(1),
                Err(LogStorageError::DecodeEntry { index: 1, .. })
            ),
            "term(1) should fail"
        );
        assert!(
            matches!(
                storage.entry(1),
                Err(LogStorageError::DecodeEntry { index: 1, .. })
            ),
            "entry(1) should fail"
        );
        assert!(
            matches!(
                storage.entries(0),
                Err(LogStorageError::DecodeEntry { index: 1, .. })
            ),
            "entries(0) should fail at index 1"
        );
        // the other entries are still readable
        assert_eq!(storage.term(0)?, Some(1));
        assert_eq!(storage.term(2)?, Some(3));
        Ok(())
    }

    #[test]
    fn missing_entry_is_an_error_not_the_end_of_the_log() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        append_all(&mut storage, &test_entries(3))?;
        // remove entry 1, so the log has a gap
        storage.db.delete(key(1)).unwrap();

        assert!(
            matches!(
                storage.term(1),
                Err(LogStorageError::MissingEntry { index: 1 })
            ),
            "term(1) should fail"
        );
        assert!(
            matches!(
                storage.entry(1),
                Err(LogStorageError::MissingEntry { index: 1 })
            ),
            "entry(1) should fail"
        );
        assert!(
            matches!(
                storage.entries(0),
                Err(LogStorageError::MissingEntry { index: 1 })
            ),
            "entries(0) should fail at index 1"
        );
        // the other entries are still readable
        assert_eq!(storage.term(0)?, Some(1));
        assert_eq!(storage.term(2)?, Some(3));
        Ok(())
    }

    #[test]
    fn missing_last_entry_is_an_error() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = open(&dir)?;
        append_all(&mut storage, &test_entries(3))?;
        // remove the last entry: len() still says 3
        storage.db.delete(key(2)).unwrap();

        assert!(
            matches!(
                storage.entries(0),
                Err(LogStorageError::MissingEntry { index: 2 })
            ),
            "entries(0) should fail at index 2"
        );
        // past the end of the log is still not an error
        assert_eq!(storage.term(3)?, None);
        Ok(())
    }

    #[test]
    fn fresh_storage_has_default_persistent_state() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();

        let storage = open(&dir)?;

        assert_eq!(
            storage.persistent_state(),
            &PersistentState {
                term: 0,
                vote: None
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn persistent_state_survives_reopen() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        let state = PersistentState {
            term: 5,
            vote: Some("node1".into()),
        };
        {
            let mut storage = open(&dir)?;
            storage.set_persistent_state(state.clone())?;
            storage.persist().await?;
            // dropped here: RocksDB locks the directory while it is open
        }

        let storage = open(&dir)?;

        assert_eq!(storage.persistent_state(), &state);
        Ok(())
    }

    #[tokio::test]
    async fn broken_persistent_state_fails_open() -> Result<(), LogStorageError> {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut storage = open(&dir)?;
            // overwrite the state with bytes that are not a valid state
            storage
                .db
                .put_cf(meta_cf(&storage.db), PERSISTENT_STATE_KEY, b"not a state")
                .unwrap();
            storage.persist().await?;
            // dropped here: RocksDB locks the directory while it is open
        }

        let result = open(&dir);

        assert!(
            matches!(result, Err(LogStorageError::DecodeState(_))),
            "open should fail on a broken persistent state"
        );
        Ok(())
    }
}
