use futures::StreamExt;
use log::info;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::StmError;
use crate::raft::{Command, Committed};

/// Logs every batch of committed commands
pub struct LoggingStm<C> {
    committed: ReceiverStream<Committed<C>>,
}

impl<C: Command> LoggingStm<C> {
    pub fn new(committed: ReceiverStream<Committed<C>>) -> Self {
        LoggingStm { committed }
    }

    pub fn spawn(self) -> JoinHandle<Result<(), StmError>> {
        tokio::spawn(self.run())
    }

    async fn run(mut self) -> Result<(), StmError> {
        while let Some(batch) = self.committed.next().await {
            info!(
                "\x1b[32mCommitted {:?}, commit length = {}\x1b[0m",
                batch.commands, batch.commit_len
            );
        }
        info!("logging stm stopped");
        Ok(())
    }
}
