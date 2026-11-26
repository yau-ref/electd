use std::io;
use std::path::Path;

use futures::{FutureExt, StreamExt};
use log::info;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::conf::{ElectdConfig, LogStorageKind};
use crate::io::{Transport, TransportTask, event_stream, state_machine_output};
use crate::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage, RocksDbLogStorage};
use crate::raft::{Command, Event, NodeId, Raft, RaftError};

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("{0}")]
    LogStorage(LogStorageError),
    #[error("{0}")]
    Raft(RaftError),
    #[error("transport failed: {0}")]
    Transport(io::Error),
    #[error("state machine output failed: {0}")]
    StateMachine(io::Error),
}

impl From<LogStorageError> for NodeError {
    fn from(err: LogStorageError) -> Self {
        NodeError::LogStorage(err)
    }
}

pub struct Node<C: Command> {
    raft: Raft<C, Box<dyn LogStorage<C>>>,
    recv_loop: TransportTask,
    send_loop: TransportTask,
    stm_output: TransportTask,
    // todo: expose it so node user can do something with this output
    commands: mpsc::Sender<Event<C>>,
    shutdown: CancellationToken,
}

impl<C: Command> Node<C> {
    // todo: ElectdConfig has too much unrelated options, better pass params in a different way
    pub fn new(cfg: &ElectdConfig, transport: Transport<C>) -> Result<Self, NodeError> {
        info!("log storage type: {:?}", cfg.log_storage);
        let storage: Box<dyn LogStorage<C>> = match cfg.log_storage {
            LogStorageKind::Mem => Box::new(MemLogStorage::<C>::new()),
            LogStorageKind::RocksDb => {
                let log_path = Path::new(&cfg.data_dir).join(&cfg.id).join("log");
                let storage = RocksDbLogStorage::<C>::open(&log_path)?;
                Box::new(storage)
            }
        };

        info!("list of nodes: {:?}", cfg.nodes);
        let shutdown = CancellationToken::new();
        let (commands, app_msgs) = event_stream::<Event<C>>();

        let Transport {
            inbox,
            outbox,
            recv_loop,
            send_loop,
        } = transport;
        let (stm_sender, stm_output) = state_machine_output::<C>();

        let own_id = NodeId::from(cfg.id.as_str());
        let peers: Vec<NodeId> = cfg
            .peers()
            .map(|(node_id, _)| NodeId::from(node_id.as_str()))
            .collect();
        let raft = Raft::new(
            own_id,
            peers,
            app_msgs.boxed(),
            inbox.map(Event::Msg).boxed(),
            outbox,
            stm_sender,
            storage,
        );

        Ok(Node {
            raft,
            recv_loop,
            send_loop,
            stm_output: stm_output.boxed(),
            commands,
            shutdown,
        })
    }

    /// Cancel it to stop the node. Await [`Node::run`] to know when it has stopped.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    pub fn commands(&self) -> mpsc::Sender<Event<C>> {
        self.commands.clone()
    }

    pub async fn run(self) -> Result<(), NodeError> {
        let recv_loop = self
            .shutdown
            .clone()
            .run_until_cancelled_owned(self.recv_loop)
            .map(|result| result.unwrap_or(Ok(())));
        info!("node started");

        let (raft, recv_loop, send_loop, stm_output) = tokio::join!(
            stop_all_on_exit(self.shutdown.clone(), self.raft.run(self.shutdown.clone())),
            stop_all_on_exit(self.shutdown.clone(), recv_loop),
            stop_all_on_exit(self.shutdown.clone(), self.send_loop),
            stop_all_on_exit(self.shutdown, self.stm_output),
        );
        info!("node stopped");
        // todo: would be better to log all errors instead of just failing on the fist one
        raft.map_err(NodeError::Raft)?;
        recv_loop.map_err(NodeError::Transport)?;
        send_loop.map_err(NodeError::Transport)?;
        stm_output.map_err(NodeError::StateMachine)?;
        Ok(())
    }
}

async fn stop_all_on_exit<T>(shutdown: CancellationToken, fut: impl Future<Output = T>) -> T {
    let _guard = shutdown.drop_guard();
    fut.await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use futures::{FutureExt, StreamExt, future};

    use super::{Node, NodeError};
    use crate::conf::{ElectdConfig, LogStorageKind};
    use crate::io::{Transport, event_stream};
    use crate::kv::KvCommand;
    use crate::raft::{NodeOutput, RaftMsg};

    fn single_node_config() -> ElectdConfig {
        ElectdConfig {
            data_dir: String::new(), // not used by mem storage
            log_storage: LogStorageKind::Mem,
            http_api_port: 0,
            id: "node0".to_string(),
            // not used: the test transport has no socket
            nodes: HashMap::from([("node0".to_string(), "127.0.0.1:0".to_string())]),
        }
    }

    /// A transport that is not connected to anything.
    fn null_transport() -> Transport<KvCommand> {
        let (_, inbox) = event_stream::<RaftMsg<KvCommand>>();
        let (outbox, mut sent) = event_stream::<NodeOutput<KvCommand>>();
        Transport {
            inbox: inbox.boxed(),
            outbox,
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
        let node = Node::<KvCommand>::new(&single_node_config(), null_transport())?;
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
