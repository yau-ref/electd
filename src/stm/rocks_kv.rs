use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use futures::StreamExt;
use log::info;
use rocksdb::{ColumnFamily, DB, DEFAULT_COLUMN_FAMILY_NAME, IteratorMode, Options, WriteBatch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::{IdempotencyKey, KvCommand, KvRequest, StmError};
use crate::raft::{Committed, LogIndex};

const KV_CF: &str = DEFAULT_COLUMN_FAMILY_NAME; // for keys and values
const META_CF: &str = "meta"; // for extra info, not visible to readers
const APPLIED_LEN_KEY: &[u8] = b"applied_len";
const IDEMPOTENCY_KEYS_CF: &str = "idempotency_keys";

fn meta_cf(db: &DB) -> &ColumnFamily {
    db.cf_handle(META_CF)
        .expect("meta column family is created on open")
}

fn idempotency_keys_cf(db: &DB) -> &ColumnFamily {
    db.cf_handle(IDEMPOTENCY_KEYS_CF)
        .expect("idempotency keys column family is created on open")
}

/// Key-value state machine backed by RocksDB
pub struct RocksDbKvStm {
    db: Arc<DB>,
    committed: ReceiverStream<Committed<KvRequest>>,
}

impl RocksDbKvStm {
    pub fn open(
        path: impl AsRef<Path>,
        committed: ReceiverStream<Committed<KvRequest>>,
    ) -> Result<Self, StmError> {
        let path = path.as_ref();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let db = DB::open_cf(&opts, path, [KV_CF, META_CF, IDEMPOTENCY_KEYS_CF])
            .map_err(|err| StmError::Backend(err.into()))?;
        info!("opened kv state machine at {:?}", path);
        Ok(RocksDbKvStm {
            db: Arc::new(db),
            committed,
        })
    }

    /// how many log entries excluding noops are applied
    pub fn applied_len(&self) -> Result<LogIndex, StmError> {
        let Some(bytes) = self
            .db
            .get_cf(meta_cf(&self.db), APPLIED_LEN_KEY)
            .map_err(|err| StmError::Backend(err.into()))?
        else {
            return Ok(0);
        };
        let bytes = <[u8; 8]>::try_from(bytes.as_slice())
            .map_err(|_| StmError::Decode("applied_len is not 8 bytes long".into()))?;
        Ok(LogIndex::from_be_bytes(bytes))
    }

    pub fn reader(&self) -> RocksDbKvReader {
        RocksDbKvReader {
            db: Arc::clone(&self.db),
        }
    }

    pub fn spawn(self) -> JoinHandle<Result<(), StmError>> {
        tokio::spawn(self.run())
    }

    async fn run(mut self) -> Result<(), StmError> {
        while let Some(committed) = self.committed.next().await {
            self.apply(committed)?;
        }
        info!("kv stm stopped");
        Ok(())
    }

    fn apply(&self, committed: Committed<KvRequest>) -> Result<(), StmError> {
        let mut batch = WriteBatch::default();
        // a batch cannot be read before it is written, so its keys are also kept here
        let mut batch_keys = HashSet::new();
        for request in committed.commands {
            if let Some(key) = request.idempotency_key {
                if batch_keys.contains(&key) || self.is_applied(&key)? {
                    info!(
                        "skipping {:?}: idempotency key {:?} is already applied",
                        request.command, key
                    );
                    continue;
                }
                batch.put_cf(idempotency_keys_cf(&self.db), key.as_str(), b"");
                batch_keys.insert(key);
            }
            match request.command {
                KvCommand::Set { key, value } => batch.put(key, value),
                KvCommand::Delete { key } => batch.delete(key),
            }
        }
        batch.put_cf(
            meta_cf(&self.db),
            APPLIED_LEN_KEY,
            committed.commit_len.to_be_bytes(),
        );
        self.db
            .write(batch)
            .map_err(|err| StmError::Backend(err.into()))
    }

    fn is_applied(&self, key: &IdempotencyKey) -> Result<bool, StmError> {
        let value = self
            .db
            .get_pinned_cf(idempotency_keys_cf(&self.db), key.as_str())
            .map_err(|err| StmError::Backend(err.into()))?;
        Ok(value.is_some())
    }
}

/// Read access
#[derive(Clone)]
pub struct RocksDbKvReader {
    db: Arc<DB>,
}

// todo: this can be part of api so it can be used for any kv stm
impl RocksDbKvReader {
    pub fn get(&self, key: &str) -> Result<Option<String>, StmError> {
        self.db
            .get(key)
            .map_err(|err| StmError::Backend(err.into()))?
            .map(decode)
            .transpose()
    }

    pub fn all(&self) -> Result<BTreeMap<String, String>, StmError> {
        let mut pairs = BTreeMap::new();
        for item in self.db.iterator(IteratorMode::Start) {
            let (key, value) = item.map_err(|err| StmError::Backend(err.into()))?;
            pairs.insert(decode(key.into_vec())?, decode(value.into_vec())?);
        }
        Ok(pairs)
    }
}

fn decode(bytes: Vec<u8>) -> Result<String, StmError> {
    String::from_utf8(bytes).map_err(|err| StmError::Decode(err.into()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use super::{APPLIED_LEN_KEY, RocksDbKvStm, meta_cf};
    use crate::io::event_stream;
    use crate::raft::{Committed, LogIndex};
    use crate::stm::{KvCommand, KvRequest, StmError};

    fn committed(commit_len: LogIndex, commands: Vec<KvRequest>) -> Committed<KvRequest> {
        Committed {
            commit_len,
            commands,
        }
    }

    /// Set request without an idempotency key
    fn set(key: &str, value: &str) -> KvRequest {
        KvRequest {
            idempotency_key: None,
            command: KvCommand::Set {
                key: key.into(),
                value: value.into(),
            },
        }
    }

    /// Delete request without an idempotency key
    fn delete(key: &str) -> KvRequest {
        KvRequest {
            idempotency_key: None,
            command: KvCommand::Delete { key: key.into() },
        }
    }

    fn with_key(idempotency_key: &str, request: KvRequest) -> KvRequest {
        KvRequest {
            idempotency_key: Some(idempotency_key.parse().unwrap()),
            ..request
        }
    }

    fn open(path: &Path) -> Result<RocksDbKvStm, StmError> {
        let (_committed, committed_stream) = event_stream::<Committed<KvRequest>>();
        RocksDbKvStm::open(path, committed_stream)
    }

    /// Value stored under `key`, None if there is no such key.
    fn get(stm: &RocksDbKvStm, key: &str) -> Option<String> {
        stm.db
            .get(key)
            .unwrap()
            .map(|bytes| String::from_utf8(bytes).unwrap())
    }

    #[test]
    fn set_update_and_delete() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let (_committed, committed_stream) = event_stream::<Committed<KvRequest>>();
        let stm = RocksDbKvStm::open(dir.path(), committed_stream)?;

        stm.apply(committed(2, vec![set("a", "1"), set("b", "2")]))?;
        assert_eq!(get(&stm, "a"), Some("1".to_string()));
        assert_eq!(get(&stm, "b"), Some("2".to_string()));

        stm.apply(committed(3, vec![set("a", "3")]))?;
        assert_eq!(get(&stm, "a"), Some("3".to_string()));

        stm.apply(committed(4, vec![delete("a")]))?;
        assert_eq!(get(&stm, "a"), None);
        // other keys are not touched
        assert_eq!(get(&stm, "b"), Some("2".to_string()));
        Ok(())
    }

    #[test]
    fn applied_len_survives_reopen() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        {
            let stm = open(dir.path())?;
            assert_eq!(stm.applied_len()?, 0);
            stm.apply(committed(3, vec![set("a", "1")]))?;
            // a batch of only no-ops moves applied_len too
            stm.apply(committed(4, vec![]))?;
            // dropped here: RocksDB locks the directory while it is open
        }

        let stm = open(dir.path())?;

        assert_eq!(stm.applied_len()?, 4);
        assert_eq!(get(&stm, "a"), Some("1".to_string()));
        Ok(())
    }

    #[test]
    fn reader_does_not_show_applied_len() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;
        stm.apply(committed(2, vec![set("a", "1")]))?;

        let reader = stm.reader();

        assert_eq!(
            reader.all()?,
            BTreeMap::from([("a".to_string(), "1".to_string())])
        );
        assert_eq!(reader.get("applied_len")?, None);
        Ok(())
    }

    #[test]
    fn retry_in_later_batch_is_skipped() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;

        stm.apply(committed(1, vec![with_key("k1", set("a", "1"))]))?;
        // a newer write from another client
        stm.apply(committed(2, vec![set("a", "2")]))?;
        // the retry must not undo the newer write
        stm.apply(committed(3, vec![with_key("k1", set("a", "1"))]))?;

        assert_eq!(get(&stm, "a"), Some("2".to_string()));
        // a batch with only skipped requests still moves applied_len
        assert_eq!(stm.applied_len()?, 3);
        Ok(())
    }

    #[test]
    fn retry_in_same_batch_is_skipped() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;

        stm.apply(committed(
            3,
            vec![
                with_key("k1", set("a", "1")),
                set("a", "2"),
                with_key("k1", set("a", "1")),
            ],
        ))?;

        assert_eq!(get(&stm, "a"), Some("2".to_string()));
        Ok(())
    }

    #[test]
    fn requests_without_key_are_always_applied() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;

        stm.apply(committed(2, vec![set("a", "1"), set("a", "2")]))?;
        stm.apply(committed(3, vec![set("a", "1")]))?;

        assert_eq!(get(&stm, "a"), Some("1".to_string()));
        Ok(())
    }

    #[test]
    fn different_keys_are_all_applied() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;

        stm.apply(committed(1, vec![with_key("k1", set("a", "1"))]))?;
        stm.apply(committed(2, vec![with_key("k2", delete("a"))]))?;

        assert_eq!(get(&stm, "a"), None);
        Ok(())
    }

    #[test]
    fn idempotency_keys_survive_reopen() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        {
            let stm = open(dir.path())?;
            stm.apply(committed(1, vec![with_key("k1", set("a", "1"))]))?;
        }

        let stm = open(dir.path())?;
        stm.apply(committed(2, vec![with_key("k1", set("a", "2"))]))?;

        assert_eq!(get(&stm, "a"), Some("1".to_string()));
        Ok(())
    }

    #[test]
    fn reader_does_not_show_idempotency_keys() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;
        stm.apply(committed(1, vec![with_key("k1", set("a", "1"))]))?;

        let reader = stm.reader();

        assert_eq!(
            reader.all()?,
            BTreeMap::from([("a".to_string(), "1".to_string())])
        );
        assert_eq!(reader.get("k1")?, None);
        Ok(())
    }

    #[test]
    fn broken_applied_len_is_an_error() -> Result<(), StmError> {
        let dir = tempfile::tempdir().unwrap();
        let stm = open(dir.path())?;
        stm.db
            .put_cf(meta_cf(&stm.db), APPLIED_LEN_KEY, b"short")
            .unwrap();

        assert!(
            matches!(stm.applied_len(), Err(StmError::Decode(_))),
            "applied_len should fail on a value that is not 8 bytes"
        );
        Ok(())
    }
}
