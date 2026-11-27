use std::path::Path;

use futures::StreamExt;
use log::info;
use rocksdb::{DB, Options, WriteBatch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::StmError;
use crate::kv::KvCommand;

/// Key-value state machine backed by RocksDB
pub struct RocksDbKvStm {
    db: DB,
    committed: ReceiverStream<Vec<KvCommand>>,
}

impl RocksDbKvStm {
    pub fn open(
        path: impl AsRef<Path>,
        committed: ReceiverStream<Vec<KvCommand>>,
    ) -> Result<Self, StmError> {
        let path = path.as_ref();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, path).map_err(|err| StmError::Backend(err.into()))?;
        info!("opened kv state machine at {:?}", path);
        Ok(RocksDbKvStm { db, committed })
    }

    pub fn spawn(self) -> JoinHandle<Result<(), StmError>> {
        tokio::spawn(self.run())
    }

    async fn run(mut self) -> Result<(), StmError> {
        while let Some(cmds) = self.committed.next().await {
            self.apply(cmds)?;
        }
        info!("kv stm stopped");
        Ok(())
    }

    // todo: after a restart Raft re-sends all committed commands
    // todo: no fsync - a lost write is replayed from the log after a restart
    fn apply(&self, cmds: Vec<KvCommand>) -> Result<(), StmError> {
        let mut batch = WriteBatch::default();
        for cmd in cmds {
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
