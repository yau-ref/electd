#[cfg(test)]
mod cluster_tests;
mod context;
mod entry;
mod error;
mod event;
pub mod log_storage;
mod messages;
mod output;
mod proposal;
mod state;
#[cfg(test)]
mod test_utils;
mod timeouts;
mod types;

pub use entry::{Entry, Payload};
pub use error::{RaftError, TimeoutsError};
pub use messages::{AppendRequest, RaftMsg};
pub use output::{Committed, NodeOutput};
pub use proposal::{Proposal, WriteError, WriteResult};
pub use timeouts::Timeouts;
pub use types::{Command, LogIndex, NodeId, Term};

use context::Context;
use event::{Event, EventStream};
use futures::{StreamExt, stream::BoxStream};
use log::info;
use log_storage::{LogStorage, LogStorageError};
use output::StepOutput;
use state::NodeRaftState;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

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

impl<C: Command, S: LogStorage<C>> Raft<C, S> {
    pub fn new(
        own_id: NodeId,
        peers: Vec<NodeId>,
        peer_channels: PeerChannels<C>,
        proposals: BoxStream<'static, Proposal<C>>,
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
        let proposals = proposals
            .map(|Proposal { command, reply }| (Event::Command(command), Some(reply)));
        let inbox = inbox.map(|msg| (Event::Msg(msg), None));
        let events: EventStream<C> = futures::stream::select(proposals, inbox).boxed();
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
        let deadline = Instant::now() + self.timeouts.random_election();
        let mut state = NodeRaftState::initial(self.log_storage.persistent_state(), deadline);

        let mut ticks = interval(self.timeouts.heartbeat);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);

        while let Some((event, reply)) = tokio::select! {
            _ = shutdown.cancelled() => None,
            _ = ticks.tick() => Some((Event::Tick, None)),
            event = self.events.next() => event,
        } {
            let election_timeout = self.timeouts.random_election();
            let (new_state, output) = self.tick(state, event, Instant::now(), election_timeout)?;
            self.persist_state_and_log(&new_state).await?;
            if let Some(reply) = reply {
                let result = match output.appended {
                    Some(_) => Ok(()),
                    None => Err(WriteError::NotLeader),
                };
                // the client may be gone already
                let _ = reply.send(result);
            }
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
        election_timeout: Duration,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        let ctx = self.context(election_timeout);
        match state {
            NodeRaftState::Leader(leader) => leader.act(ctx, event, now),
            NodeRaftState::Candidate(candidate) => candidate.act(ctx, event, now),
            NodeRaftState::Follower(follower) => follower.act(ctx, event, now),
        }
    }

    fn context(&mut self, election_timeout: Duration) -> Context<'_, C> {
        Context {
            own_id: &self.own_id,
            peers: &self.peers,
            election_timeout,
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
    use tokio::sync::oneshot;
    use tokio::time::Duration;
    use tokio_util::sync::CancellationToken;

    use super::{
        Committed, Entry, Event, LogIndex, NodeOutput, NodeRaftState, PeerChannels, Proposal,
        Raft, RaftError, RaftMsg, Term, WriteError,
    };
    use crate::io::event_stream;
    use crate::raft::log_storage::{
        LogStorage, LogStorageError, MemLogStorage, PersistFuture, PersistentState,
    };
    use crate::raft::test_utils::{
        TEST_ELECTION_TIMEOUT, TEST_TIMEOUTS, noop_entry, set_command, set_entry, test_raft,
    };
    use crate::stm::KvCommand;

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
        let (_commands_sender, commands) = event_stream::<Proposal<KvCommand>>();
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
        let (_commands_sender, commands) = event_stream::<Proposal<KvCommand>>();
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

    #[tokio::test]
    async fn follower_replies_not_leader_to_proposal() {
        let (proposals_sender, proposals) = event_stream::<Proposal<KvCommand>>();
        // kept alive, so run() does not stop by itself
        let (_inbox_sender, inbox) = event_stream::<RaftMsg<KvCommand>>();
        let (node_output_sender, _node_output) = event_stream::<NodeOutput<KvCommand>>();
        let (committed_sender, _committed) = event_stream::<Committed<KvCommand>>();
        let raft = Raft::new(
            "node0".into(),
            vec!["node1".into()],
            PeerChannels {
                inbox: inbox.boxed(),
                outbox: node_output_sender,
            },
            proposals.boxed(),
            committed_sender,
            MemLogStorage::new(),
            0,
            TEST_TIMEOUTS,
        );
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(raft.run(shutdown.clone()));

        // a new node stays a follower until its election timeout
        let (reply, result) = oneshot::channel();
        proposals_sender
            .send(Proposal {
                command: set_command("a", "1"),
                reply,
            })
            .await
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), result)
            .await
            .expect("no reply to the proposal");
        assert_eq!(result, Ok(Err(WriteError::NotLeader)));

        shutdown.cancel();
        run.await.expect("raft task panicked").expect("raft failed");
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

        let state = NodeRaftState::initial(raft.log_storage.persistent_state(), now);
        let (_, out) = raft.tick(
            state,
            Event::Msg(RaftMsg::VoteRequest {
                term: 5,
                candidate_id: "node2".into(),
                log_length: 0,
                log_term: 0,
            }),
            now,
            TEST_ELECTION_TIMEOUT,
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
