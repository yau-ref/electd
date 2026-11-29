use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use futures::StreamExt;
use log::info;
use rocksdb::{DB, IteratorMode, Options, WriteBatch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::StmError;
use crate::kv::KvCommand;
use crate::raft::Committed;

/// Key-value state machine backed by RocksDB
pub struct RocksDbKvStm {
    db: Arc<DB>,
    committed: ReceiverStream<Committed<KvCommand>>,
}

impl RocksDbKvStm {
    pub fn open(
        path: impl AsRef<Path>,
        committed: ReceiverStream<Committed<KvCommand>>,
    ) -> Result<Self, StmError> {
        let path = path.as_ref();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, path).map_err(|err| StmError::Backend(err.into()))?;
        info!("opened kv state machine at {:?}", path);
        Ok(RocksDbKvStm {
            db: Arc::new(db),
            committed,
        })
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

    // todo: after a restart Raft re-sends all committed commands
    // todo: no fsync - a lost write is replayed from the log after a restart
    fn apply(&self, committed: Committed<KvCommand>) -> Result<(), StmError> {
        let mut batch = WriteBatch::default();
        for cmd in committed.commands {
            match cmd {
                KvCommand::Set { key, value } => batch.put(key, value),
                KvCommand::Delete { key } => batch.delete(key),
            }
        }
        self.db
            .write(batch)
            .map_err(|err| StmError::Backend(err.into()))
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
    use super::RocksDbKvStm;
    use crate::io::event_stream;
    use crate::kv::KvCommand;
    use crate::raft::{Committed, LogIndex};
    use crate::stm::StmError;

    fn committed(commit_len: LogIndex, commands: Vec<KvCommand>) -> Committed<KvCommand> {
        Committed {
            commit_len,
            commands,
        }
    }

    fn set(key: &str, value: &str) -> KvCommand {
        KvCommand::Set {
            key: key.into(),
            value: value.into(),
        }
    }

    fn delete(key: &str) -> KvCommand {
        KvCommand::Delete { key: key.into() }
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
        let (_committed, committed_stream) = event_stream::<Committed<KvCommand>>();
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
}
