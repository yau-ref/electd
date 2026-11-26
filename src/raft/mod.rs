mod candidate;
mod follower;
mod leader;
pub mod log_storage;
mod state;
#[cfg(test)]
mod test_utils;
mod types;

pub use types::{AppendRequest, Command, Entry, Event, LogIndex, NodeId, Payload, RaftMsg, Term};

use follower::Follower;
use futures::{StreamExt, stream::BoxStream};
use log::info;
use log_storage::{LogStorage, LogStorageError};
use state::NodeRaftState;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;
use types::PersistentState;

// todo: make this configurable
// election timeout is a random value between 150ms and 300ms
// which serves two purposes: start election when no heartbeat come from leader and
// to restart an ongoing election if it takes too long
const ELECTION_TIMEOUT_MIN_MILLIS: usize = 5000; // 150ms in the paper
const ELECTION_TIMEOUT_MAX_MILLIS: usize = 6000; // 300ms in the paper
const HEARTBEAT_MILLIS: u64 = 3000; // supposed to be /10 of election timeout

#[derive(Debug, thiserror::Error)]
pub enum RaftError {
    #[error("{0}")]
    LogStorage(LogStorageError),
    #[error("node output channel is closed")]
    NodeOutputClosed,
    #[error("state machine output channel is closed")]
    StateMachineOutputClosed,
}

impl From<LogStorageError> for RaftError {
    fn from(err: LogStorageError) -> Self {
        RaftError::LogStorage(err)
    }
}

pub struct Raft<C: Command, S: LogStorage<C>> {
    peers: Vec<NodeId>,
    // todo: might need mutex here
    own_id: NodeId,
    election_timeout: usize,
    events: EventStream<C>,
    log_storage: S,
    node_output: mpsc::Sender<NodeOutput<C>>,
    stm_output: mpsc::Sender<Vec<C>>,
}

#[derive(Debug)]
pub enum NodeOutput<C> {
    All(RaftMsg<C>),
    One((NodeId, RaftMsg<C>)),
}

/// What a single step of Raft produced.
#[derive(Debug)]
struct StepOutput<C> {
    // messages for other nodes
    msgs: Vec<NodeOutput<C>>,
    // commands that just became committed, in log order
    committed: Vec<C>,
}

// todo: consider having a singleton empty
// written by hand: #[derive(Default)] would require C: Default
impl<C> Default for StepOutput<C> {
    fn default() -> Self {
        StepOutput {
            msgs: vec![],
            committed: vec![],
        }
    }
}

impl<C> StepOutput<C> {
    /// Output with messages only, nothing committed.
    fn msgs(msgs: Vec<NodeOutput<C>>) -> Self {
        StepOutput {
            msgs,
            committed: vec![],
        }
    }
}

pub type EventStream<C> = BoxStream<'static, Event<C>>;

impl<C: Command, S: LogStorage<C>> Raft<C, S> {
    pub fn new(
        cfg: &crate::conf::ElectdConfig,
        app_msgs: EventStream<C>,
        node_msgs: EventStream<C>,
        node_output: mpsc::Sender<NodeOutput<C>>,
        stm_output: mpsc::Sender<Vec<C>>,
        log_storage: S,
    ) -> Self {
        let own_id = NodeId::from(cfg.id.as_str());
        let peers: Vec<NodeId> = cfg
            .peers()
            .map(|(node_id, _)| NodeId::from(node_id.as_str()))
            .collect();
        let events: EventStream<C> = futures::stream::select(app_msgs, node_msgs).boxed();
        let election_timeout =
            rand::random_range(ELECTION_TIMEOUT_MIN_MILLIS..=ELECTION_TIMEOUT_MAX_MILLIS);
        Raft {
            peers,
            log_storage,
            own_id,
            election_timeout,
            events,
            node_output,
            stm_output,
        }
    }

    // todo: this is for tests only
    pub fn new_simple(
        node_id: NodeId,
        peers: Vec<NodeId>,
        app_msgs: EventStream<C>,
        node_msgs: EventStream<C>,
        node_output: mpsc::Sender<NodeOutput<C>>,
        stm_output: mpsc::Sender<Vec<C>>,
        log_storage: S,
    ) -> Self {
        Raft {
            peers,
            node_output,
            stm_output,
            log_storage,
            own_id: node_id,
            election_timeout: 1000,
            events: futures::stream::select(app_msgs, node_msgs).boxed(),
        }
    }

    pub async fn run(mut self, shutdown: CancellationToken) -> Result<(), RaftError> {
        let mut state = self.initial_state(Instant::now());

        // todo: consider setting interval.set_missed_tick_behavior
        let mut ticks = interval(Duration::from_millis(HEARTBEAT_MILLIS));

        while let Some(event) = tokio::select! {
            _ = shutdown.cancelled() => None,
            _ = ticks.tick() => Some(Event::Tick),
            event = self.events.next() => event,
        } {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", state, event);
            }
            let (new_state, output) = self.tick(state, event, Instant::now())?;
            self.persist_state_and_log(&new_state).await?;
            Self::send_output(&self.node_output, &self.stm_output, output).await?;
            state = new_state
        }

        info!("raft stopped in state {}", state);
        // each event is already persisted above, this one also reports the error
        Ok(self.log_storage.persist().await?)
    }

    fn initial_state(&self, now: Instant) -> NodeRaftState {
        let PersistentState { term, vote } = self.log_storage.persistent_state().clone();
        NodeRaftState::Follower(Follower {
            voted_for: vote,
            ..Follower::new(term, now)
        })
    }

    async fn persist_state_and_log(
        &mut self,
        new_state: &NodeRaftState,
    ) -> Result<(), LogStorageError> {
        self.save_persistent_state(new_state)?;
        self.log_storage.persist().await
    }

    fn save_persistent_state(&mut self, state: &NodeRaftState) -> Result<(), LogStorageError> {
        let new_state = state.persistent_state(&self.own_id);
        if &new_state != self.log_storage.persistent_state() {
            self.log_storage.set_persistent_state(new_state)?;
        }
        Ok(())
    }

    fn tick(
        &mut self,
        state: NodeRaftState,
        event: Event<C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        match state {
            NodeRaftState::Leader(leader) => leader.act(self, event, now),
            NodeRaftState::Candidate(candidate) => candidate.act(self, event, now),
            NodeRaftState::Follower(follower) => follower.act(self, event, now),
        }
    }

    async fn send_output(
        node_output: &mpsc::Sender<NodeOutput<C>>,
        stm_output: &mpsc::Sender<Vec<C>>,
        output: StepOutput<C>,
    ) -> Result<(), RaftError> {
        // send fails only when the receiver is gone, the channel never reopens - no rety
        let StepOutput { msgs, committed } = output;
        if !committed.is_empty() {
            stm_output
                .send(committed)
                .await
                .map_err(|_| RaftError::StateMachineOutputClosed)?;
        }
        for msg in msgs {
            node_output
                .send(msg)
                .await
                .map_err(|_| RaftError::NodeOutputClosed)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use futures::StreamExt;
    use tokio::time::Duration;
    use tokio_util::sync::CancellationToken;

    use super::{
        Entry, Event, LogIndex, NodeOutput, PersistentState, Raft, RaftError, RaftMsg, Term,
    };
    use crate::io::event_stream;
    use crate::kv::KvCommand;
    use crate::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage, PersistFuture};
    use crate::raft::test_utils::test_raft;

    /// Memory storage where every `persist()` fails, like on a full disk.
    struct FailingPersistStorage(MemLogStorage<KvCommand>);

    impl LogStorage<KvCommand> for FailingPersistStorage {
        fn append(&mut self, entry: Entry<KvCommand>) -> Result<LogIndex, LogStorageError> {
            self.0.append(entry)
        }

        fn truncate(&mut self, len: LogIndex) -> Result<(), LogStorageError> {
            self.0.truncate(len)
        }

        fn entry(&self, index: LogIndex) -> Result<Option<Entry<KvCommand>>, LogStorageError> {
            self.0.entry(index)
        }

        fn entries(&self, from_index: LogIndex) -> Result<Vec<Entry<KvCommand>>, LogStorageError> {
            self.0.entries(from_index)
        }

        fn len(&self) -> LogIndex {
            self.0.len()
        }

        fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError> {
            self.0.term(index)
        }

        fn commit(&mut self, len: LogIndex) -> Result<Vec<Entry<KvCommand>>, LogStorageError> {
            self.0.commit(len)
        }

        fn committed(&self) -> LogIndex {
            self.0.committed()
        }

        fn persistent_state(&self) -> &PersistentState {
            self.0.persistent_state()
        }

        fn set_persistent_state(&mut self, state: PersistentState) -> Result<(), LogStorageError> {
            self.0.set_persistent_state(state)
        }

        fn persist(&mut self) -> PersistFuture<'_> {
            let result = if self.0.persistent_state().term > 0 {
                Err(LogStorageError::Backend("disk full".into()))
            } else {
                Ok(())
            };
            Box::pin(async move { result })
        }
    }

    #[tokio::test]
    async fn run_stops_without_sending_when_persist_fails() {
        // senders are kept alive, so the event stream does not end by itself
        let (_app_sender, app_msgs) = event_stream::<Event<KvCommand>>();
        let (node_sender, node_msgs) = event_stream::<Event<KvCommand>>();
        let (node_output_sender, mut node_output) = event_stream::<NodeOutput<KvCommand>>();
        let (stm_output_sender, _stm_output) = event_stream::<Vec<KvCommand>>();
        let raft = Raft::new_simple(
            "node0".into(),
            vec!["node1".into()],
            app_msgs.boxed(),
            node_msgs.boxed(),
            node_output_sender,
            stm_output_sender,
            FailingPersistStorage(MemLogStorage::new()),
        );

        // a follower answers a vote request, so this step has a message to send.
        // run() also sees a tick at the start, and select! picks the order at random.
        // The tick keeps term 0, so its persist succeeds: only the vote step can fail.
        node_sender
            .send(Event::Msg(RaftMsg::VoteRequest {
                candidate_id: "node1".into(),
                term: 1,
                log_length: 0,
                log_term: 0,
            }))
            .await
            .unwrap();

        let run = raft.run(CancellationToken::new());
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("raft did not stop after a failed persist");

        // persist fails only at term 1, so this error also shows that the vote step ran
        assert!(
            matches!(
                result,
                Err(RaftError::LogStorage(LogStorageError::Backend(_)))
            ),
            "unexpected result: {:?}",
            result
        );
        // run() has returned and dropped its sender: the stream ends without any message
        assert!(node_output.next().await.is_none(), "a message was sent");
    }

    #[tokio::test]
    async fn run_stops_when_output_channel_is_closed() {
        // senders are kept alive, so the event stream does not end by itself
        let (_app_sender, app_msgs) = event_stream::<Event<KvCommand>>();
        let (node_sender, node_msgs) = event_stream::<Event<KvCommand>>();
        // the receiver is dropped right away, like a send loop that has stopped
        let (node_output_sender, _) = event_stream::<NodeOutput<KvCommand>>();
        let (stm_output_sender, _stm_output) = event_stream::<Vec<KvCommand>>();
        let raft = Raft::new_simple(
            "node0".into(),
            vec!["node1".into()],
            app_msgs.boxed(),
            node_msgs.boxed(),
            node_output_sender,
            stm_output_sender,
            MemLogStorage::new(),
        );

        // a follower answers a vote request, so this step has a message to send
        node_sender
            .send(Event::Msg(RaftMsg::VoteRequest {
                candidate_id: "node1".into(),
                term: 1,
                log_length: 0,
                log_term: 0,
            }))
            .await
            .unwrap();

        // nothing cancels run(): before the fix it ignored the failed send and never returned
        let run = raft.run(CancellationToken::new());
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("raft did not stop after its output channel closed");

        assert!(
            matches!(result, Err(RaftError::NodeOutputClosed)),
            "unexpected result: {:?}",
            result
        );
    }

    #[test]
    fn restarted_node_does_not_vote_twice_in_same_term() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();
        // before the restart the node voted for node1 in term 5
        raft.log_storage.set_persistent_state(PersistentState {
            term: 5,
            vote: Some("node1".into()),
        })?;

        let state = raft.initial_state(now);
        let (_, out) = raft.tick(
            state,
            Event::Msg(RaftMsg::VoteRequest {
                term: 5,
                candidate_id: "node2".into(),
                log_length: 0,
                log_term: 0,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 5,
                granted: false,
            }))] if &**recipient == "node2" && &**sender == "node0"
        ));
        Ok(())
    }
}
