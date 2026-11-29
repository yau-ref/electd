mod candidate;
mod context;
mod follower;
mod leader;
pub mod log_storage;
mod state;
#[cfg(test)]
mod test_utils;
mod types;

pub use types::{
    AppendRequest, Command, Committed, Entry, LogIndex, NodeId, Payload, RaftMsg, Term,
};

use context::Context;
use follower::Follower;
use futures::{StreamExt, stream::BoxStream};
use log::info;
use log_storage::{LogStorage, LogStorageError};
use state::NodeRaftState;
use std::ops::RangeInclusive;
use std::time::Instant;
use tokio::sync::{mpsc, watch};
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;
use types::{Event, PersistentState};

#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    /// Starts an election when no heartbeat comes from the leader,
    /// and restarts an ongoing election that takes too long.
    /// The caller picks it at random, so nodes don't time out together
    /// (the paper uses a value between 150ms and 300ms)
    pub election: Duration,
    /// Interval between ticks - the leader sends a heartbeat on each tick.
    /// Should be about 1/10 of the election timeout
    pub heartbeat: Duration,
}

impl Timeouts {
    pub const ELECTION_MIN_MS: u64 = 150;
    pub const ELECTION_MAX_MS: u64 = 300;
    pub const HEARTBEAT_MS: u64 = 50;

    pub fn default_randomized() -> Self {
        Timeouts {
            election: Duration::from_millis(rand::random_range(
                Self::ELECTION_MIN_MS..=Self::ELECTION_MAX_MS,
            )),
            heartbeat: Duration::from_millis(Self::HEARTBEAT_MS),
        }
    }

    pub fn new(election_ms: RangeInclusive<u64>, heartbeat_ms: u64) -> Result<Self, TimeoutsError> {
        if heartbeat_ms == 0 {
            return Err(TimeoutsError::ZeroHeartbeat);
        }
        if election_ms.is_empty() {
            return Err(TimeoutsError::EmptyElectionRange {
                min: *election_ms.start(),
                max: *election_ms.end(),
            });
        }
        Ok(Timeouts {
            election: Duration::from_millis(rand::random_range(election_ms)),
            heartbeat: Duration::from_millis(heartbeat_ms),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TimeoutsError {
    #[error("election timeout min ({min}ms) is greater than max ({max}ms)")]
    EmptyElectionRange { min: u64, max: u64 },
    #[error("heartbeat must be greater than 0")]
    ZeroHeartbeat,
}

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
    own_id: NodeId,
    timeouts: Timeouts,
    events: EventStream<C>,
    log_storage: S,
    commit_len: LogIndex,
    node_output: mpsc::Sender<NodeOutput<C>>,
    committed: mpsc::Sender<Committed<C>>,
    leader: watch::Sender<Option<NodeId>>,
}

pub struct PeerChannels<C> {
    /// Messages from other nodes
    pub inbox: BoxStream<'static, RaftMsg<C>>,
    /// Messages for other nodes
    pub outbox: mpsc::Sender<NodeOutput<C>>,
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
    commit_len: Option<LogIndex>,
}

// written by hand: #[derive(Default)] would require C: Default
impl<C> Default for StepOutput<C> {
    fn default() -> Self {
        StepOutput {
            msgs: vec![],
            commit_len: None,
        }
    }
}

impl<C> StepOutput<C> {
    /// Output with messages only, nothing committed.
    fn msgs(msgs: Vec<NodeOutput<C>>) -> Self {
        StepOutput {
            msgs,
            commit_len: None,
        }
    }
}

type EventStream<C> = BoxStream<'static, Event<C>>;

impl<C: Command, S: LogStorage<C>> Raft<C, S> {
    pub fn new(
        own_id: NodeId,
        peers: Vec<NodeId>,
        peer_channels: PeerChannels<C>,
        commands: BoxStream<'static, C>,
        committed: mpsc::Sender<Committed<C>>,
        log_storage: S,
        // log entries the state machine has already applied
        commit_len: LogIndex,
        timeouts: Timeouts,
    ) -> Self {
        let PeerChannels {
            inbox,
            outbox: node_output,
        } = peer_channels;
        let commands = commands.map(Event::Command);
        let inbox = inbox.map(Event::Msg);
        let events: EventStream<C> = futures::stream::select(commands, inbox).boxed();
        // dropping receiver because will use subscribe() on sender
        let (leader, _) = watch::channel(None);
        Raft {
            peers,
            log_storage,
            commit_len,
            own_id,
            timeouts,
            events,
            node_output,
            committed,
            leader,
        }
    }

    pub fn leader_watch(&self) -> watch::Receiver<Option<NodeId>> {
        self.leader.subscribe()
    }

    pub async fn run(mut self, shutdown: CancellationToken) -> Result<(), RaftError> {
        let mut state = self.initial_state(Instant::now());

        // todo: consider setting interval.set_missed_tick_behavior
        let mut ticks = interval(self.timeouts.heartbeat);

        while let Some(event) = tokio::select! {
            _ = shutdown.cancelled() => None,
            _ = ticks.tick() => Some(Event::Tick),
            event = self.events.next() => event,
        } {
            let (new_state, output) = self.tick(state, event, Instant::now())?;
            self.persist_state_and_log(&new_state).await?;
            // read the committed commands only after the log is persisted
            let committed = match output.commit_len {
                Some(len) => self.commit(len)?,
                None => None,
            };
            Self::send_output(&self.node_output, &self.committed, output.msgs, committed).await?;
            state = new_state;
            self.leader.send_replace(state.leader_id(&self.own_id));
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
            NodeRaftState::Leader(leader) => leader.act(self.ctx(), event, now),
            NodeRaftState::Candidate(candidate) => candidate.act(self.ctx(), event, now),
            NodeRaftState::Follower(follower) => follower.act(self.ctx(), event, now),
        }
    }

    fn ctx(&mut self) -> Context<'_, C> {
        Context {
            own_id: &self.own_id,
            peers: &self.peers,
            timeouts: self.timeouts,
            commit_len: self.commit_len,
            log: &mut self.log_storage,
        }
    }

    /// Returns the newly committed commands excluding noops,
    fn commit(&mut self, len: LogIndex) -> Result<Option<Committed<C>>, LogStorageError> {
        if len <= self.commit_len {
            return Ok(None);
        }
        let entries = self.log_storage.entries_range(self.commit_len, len)?;
        self.commit_len = len;
        let commands = entries
            .into_iter()
            .filter_map(|entry| entry.payload.into_command())
            .collect();
        // sent even without commands, so the state machine knows the exact commit length
        Ok(Some(Committed {
            commit_len: len,
            commands,
        }))
    }

    async fn send_output(
        node_output: &mpsc::Sender<NodeOutput<C>>,
        committed: &mpsc::Sender<Committed<C>>,
        msgs: Vec<NodeOutput<C>>,
        batch: Option<Committed<C>>,
    ) -> Result<(), RaftError> {
        // send fails only when the receiver is gone, the channel never reopens - no retry
        if let Some(batch) = batch {
            committed
                .send(batch)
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
        Committed, Entry, Event, LogIndex, NodeOutput, PeerChannels, PersistentState, Raft,
        RaftError, RaftMsg, Term,
    };
    use crate::io::event_stream;
    use crate::kv::KvCommand;
    use crate::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage, PersistFuture};
    use crate::raft::test_utils::{TEST_TIMEOUTS, noop_entry, set_entry, test_raft};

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

        fn entries_range(
            &self,
            from_index: LogIndex,
            to_index: LogIndex,
        ) -> Result<Vec<Entry<KvCommand>>, LogStorageError> {
            self.0.entries_range(from_index, to_index)
        }

        fn len(&self) -> LogIndex {
            self.0.len()
        }

        fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError> {
            self.0.term(index)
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
        let (_commands_sender, commands) = event_stream::<KvCommand>();
        let (inbox_sender, inbox) = event_stream::<RaftMsg<KvCommand>>();
        let (node_output_sender, mut node_output) = event_stream::<NodeOutput<KvCommand>>();
        let (committed_sender, _committed) = event_stream::<Committed<KvCommand>>();
        let raft = Raft::new(
            "node0".into(),
            vec!["node1".into()],
            PeerChannels {
                inbox: inbox.boxed(),
                outbox: node_output_sender,
            },
            commands.boxed(),
            committed_sender,
            FailingPersistStorage(MemLogStorage::new()),
            0,
            TEST_TIMEOUTS,
        );

        // a follower answers a vote request, so this step has a message to send.
        // run() also sees a tick at the start, and select! picks the order at random.
        // The tick keeps term 0, so its persist succeeds: only the vote step can fail.
        inbox_sender
            .send(RaftMsg::VoteRequest {
                candidate_id: "node1".into(),
                term: 1,
                log_length: 0,
                log_term: 0,
            })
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
        let (_commands_sender, commands) = event_stream::<KvCommand>();
        let (inbox_sender, inbox) = event_stream::<RaftMsg<KvCommand>>();
        // the receiver is dropped right away, like a send loop that has stopped
        let (node_output_sender, _) = event_stream::<NodeOutput<KvCommand>>();
        let (committed_sender, _committed) = event_stream::<Committed<KvCommand>>();
        let raft = Raft::new(
            "node0".into(),
            vec!["node1".into()],
            PeerChannels {
                inbox: inbox.boxed(),
                outbox: node_output_sender,
            },
            commands.boxed(),
            committed_sender,
            MemLogStorage::new(),
            0,
            TEST_TIMEOUTS,
        );

        // a follower answers a vote request, so this step has a message to send
        inbox_sender
            .send(RaftMsg::VoteRequest {
                candidate_id: "node1".into(),
                term: 1,
                log_length: 0,
                log_term: 0,
            })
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

    #[test]
    fn commit_returns_new_commands_without_noops() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(1))?;
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        raft.log_storage.append(set_entry(1, "b", "2"))?;

        // only the no-op: still a batch, so the state machine learns the commit length
        assert_eq!(
            raft.commit(1)?,
            Some(Committed {
                commit_len: 1,
                commands: vec![],
            })
        );
        // the no-op is not sent again, only the new command
        assert_eq!(
            raft.commit(2)?,
            Some(Committed {
                commit_len: 2,
                commands: vec![KvCommand::Set {
                    key: "a".to_string(),
                    value: "1".to_string(),
                }],
            })
        );
        // a length that is not past the commit length gives nothing
        assert_eq!(raft.commit(2)?, None);
        assert_eq!(raft.commit(1)?, None);
        assert_eq!(raft.commit_len, 2);
        assert_eq!(
            raft.commit(3)?,
            Some(Committed {
                commit_len: 3,
                commands: vec![KvCommand::Set {
                    key: "b".to_string(),
                    value: "2".to_string(),
                }],
            })
        );
        assert_eq!(raft.commit_len, 3);
        Ok(())
    }
}
