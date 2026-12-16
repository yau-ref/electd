use std::io;

use futures::{FutureExt, StreamExt};
use log::info;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::io::{Transport, TransportTask, event_stream};
use crate::raft::log_storage::LogStorage;
use crate::raft::{Command, Committed, LogIndex, NodeId, Proposal, Raft, RaftError, Timeouts};

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("{0}")]
    Raft(RaftError),
    #[error("transport failed: {0}")]
    Transport(io::Error),
}

pub struct Node<C: Command> {
    raft: Raft<C, Box<dyn LogStorage<C>>>,
    recv_loop: TransportTask,
    send_loop: TransportTask,
    commands: mpsc::Sender<Proposal<C>>,
    leader: watch::Receiver<Option<NodeId>>,
    shutdown: CancellationToken,
}

impl<C: Command> Node<C> {
    pub fn new(
        own_id: NodeId,
        peers: Vec<NodeId>,
        storage: Box<dyn LogStorage<C>>,
        transport: Transport<C>,
        committed: mpsc::Sender<Committed<C>>,
        // log entries the state machine has already applied
        commit_len: LogIndex,
        timeouts: Timeouts,
    ) -> Self {
        let shutdown = CancellationToken::new();
        let (commands, app_msgs) = event_stream::<Proposal<C>>();

        let Transport {
            channels,
            recv_loop,
            send_loop,
        } = transport;

        let raft = Raft::new(
            own_id,
            peers,
            channels,
            app_msgs.boxed(),
            committed,
            storage,
            commit_len,
            timeouts,
        );
        let leader = raft.leader_watch();

        Node {
            raft,
            recv_loop,
            send_loop,
            commands,
            leader,
            shutdown,
        }
    }

    /// Cancel it to stop the node. Await [`Node::run`] to know when it has stopped.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    pub fn commands(&self) -> mpsc::Sender<Proposal<C>> {
        self.commands.clone()
    }

    pub fn leader(&self) -> watch::Receiver<Option<NodeId>> {
        self.leader.clone()
    }

    pub async fn run(self) -> Result<(), NodeError> {
        let recv_loop = self
            .shutdown
            .clone()
            .run_until_cancelled_owned(self.recv_loop)
            .map(|result| result.unwrap_or(Ok(())));
        info!("node started");

        let (raft, recv_loop, send_loop) = tokio::join!(
            stop_all_on_exit(self.shutdown.clone(), self.raft.run(self.shutdown.clone())),
            stop_all_on_exit(self.shutdown.clone(), recv_loop),
            stop_all_on_exit(self.shutdown, self.send_loop),
        );
        info!("node stopped");
        // todo: would be better to log all errors instead of just failing on the first one
        raft.map_err(NodeError::Raft)?;
        recv_loop.map_err(NodeError::Transport)?;
        send_loop.map_err(NodeError::Transport)?;
        Ok(())
    }
}

async fn stop_all_on_exit<T>(shutdown: CancellationToken, fut: impl Future<Output = T>) -> T {
    let _guard = shutdown.drop_guard();
    fut.await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::{FutureExt, StreamExt, future};

    use super::{Node, NodeError};
    use crate::io::{Transport, event_stream};
    use crate::raft::log_storage::MemLogStorage;
    use crate::raft::{Committed, NodeOutput, PeerChannels, RaftMsg, Timeouts};
    use crate::stm::KvCommand;

    /// A transport that is not connected to anything.
    fn null_transport() -> Transport<KvCommand> {
        let (_, inbox) = event_stream::<RaftMsg<KvCommand>>();
        let (outbox, mut sent) = event_stream::<NodeOutput<KvCommand>>();
        Transport {
            channels: PeerChannels {
                inbox: inbox.boxed(),
                outbox,
            },
            // never ends by itself, so the test also checks that the node cancels it
            recv_loop: future::pending::<Result<(), std::io::Error>>().boxed(),
            send_loop: async move {
                while sent.next().await.is_some() {}
                Ok::<(), std::io::Error>(())
            }
            .boxed(),
        }
    }

    #[tokio::test]
    async fn run_returns_after_shutdown() -> Result<(), NodeError> {
        let (committed, _committed) = event_stream::<Committed<KvCommand>>();
        let node = Node::new(
            "node0".into(),
            vec![],
            Box::new(MemLogStorage::<KvCommand>::new()),
            null_transport(),
            committed,
            0,
            Timeouts {
                election: Duration::from_millis(5000)..=Duration::from_millis(5000),
                heartbeat: Duration::from_millis(3000),
            },
        );
        let shutdown = node.cancellation_token();
        // spawning also checks at compile time that `run()` is Send
        let task = tokio::spawn(node.run());

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!task.is_finished(), "node stopped before shutdown");
        shutdown.cancel();

        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("node did not stop in time")
            .expect("node task panicked")?;
        assert!(shutdown.is_cancelled());
        Ok(())
    }
}
