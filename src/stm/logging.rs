use futures::StreamExt;
use log::info;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::StmError;
use crate::raft::Command;

/// Logs every batch of committed commands
pub struct LoggingStm<C> {
    committed: ReceiverStream<Vec<C>>,
}

impl<C: Command> LoggingStm<C> {
    pub fn new(committed: ReceiverStream<Vec<C>>) -> Self {
        LoggingStm { committed }
    }

    pub fn spawn(self) -> JoinHandle<Result<(), StmError>> {
        tokio::spawn(self.run())
    }

    async fn run(mut self) -> Result<(), StmError> {
        while let Some(cmds) = self.committed.next().await {
            info!("\x1b[32mCommitted {:?}\x1b[0m", cmds);
        }
        info!("logging stm stopped");
        Ok(())
    }
}
