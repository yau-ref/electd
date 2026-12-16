use std::collections::VecDeque;
use std::time::{Duration, Instant};

use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::io::event_stream;
use crate::raft::context::Context;
use crate::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage};
use crate::raft::{
    Command, Committed, Entry, Event, NodeId, NodeOutput, NodeRaftState, Payload, PeerChannels,
    Proposal, Raft, RaftMsg, Term, Timeouts,
};
use crate::stm::KvCommand;

pub(super) const TEST_ELECTION_TIMEOUT: Duration = Duration::from_millis(5000);

/// Fixed timeouts, so tests don't depend on a random value.
pub(super) const TEST_TIMEOUTS: Timeouts = Timeouts {
    election: TEST_ELECTION_TIMEOUT..=TEST_ELECTION_TIMEOUT,
    heartbeat: Duration::from_millis(3000),
};

type TestRaft = Raft<KvCommand, MemLogStorage<KvCommand>>;

impl<C: Command, S: LogStorage<C>> Raft<C, S> {
    /// Context for one step, with the fixed test election timeout.
    pub(super) fn ctx(&mut self) -> Context<'_, C> {
        self.context(TEST_ELECTION_TIMEOUT)
    }
}

/// Raft for "node0", with peers "node1" to "node{num_peers}".
pub(super) fn test_raft(
    num_peers: usize,
) -> (
    TestRaft,
    ReceiverStream<NodeOutput<KvCommand>>,
    ReceiverStream<Committed<KvCommand>>,
) {
    let peers: Vec<NodeId> = (1..=num_peers)
        .map(|index| format!("node{}", index).into())
        .collect();
    test_node("node0".into(), peers)
}

/// Raft with any id and peers, with memory storage and test timeouts.
pub(super) fn test_node(
    own_id: NodeId,
    peers: Vec<NodeId>,
) -> (
    TestRaft,
    ReceiverStream<NodeOutput<KvCommand>>,
    ReceiverStream<Committed<KvCommand>>,
) {
    let (_, commands) = event_stream::<Proposal<KvCommand>>();
    let (_, inbox) = event_stream::<RaftMsg<KvCommand>>();
    let (node_output_sender, node_output) = event_stream::<NodeOutput<KvCommand>>();
    let (committed_sender, committed) = event_stream::<Committed<KvCommand>>();

    let raft = Raft::new(
        own_id,
        peers,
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
    (raft, node_output, committed)
}

/// No-op log entry, as a new leader appends it.
pub(super) fn noop_entry(term: Term) -> Entry<KvCommand> {
    Entry {
        term,
        payload: Payload::Noop,
    }
}

/// Log entry holding a `Set` command.
pub(super) fn set_entry(term: Term, key: &str, value: &str) -> Entry<KvCommand> {
    Entry {
        term,
        payload: Payload::Command(set_command(key, value)),
    }
}

/// `Set` command, as a client sends it.
pub(super) fn set_command(key: &str, value: &str) -> KvCommand {
    KvCommand::Set {
        key: key.to_string(),
        value: value.to_string(),
    }
}

/// One node of a [`TestCluster`].
struct ClusterNode {
    raft: TestRaft,
    /// None only inside a step, while `tick()` owns the state
    state: Option<NodeRaftState>,
    /// Each node has its own clock, so a test can choose which node times out first
    now: Instant,
    /// Commands this node committed, in order, as its state machine gets them
    committed: Vec<KvCommand>,
}

/// Several Raft nodes in one test, named "node0", "node1", ...
/// Messages go into a queue, not to a network, and arrive only on `deliver_all()`.
/// Nothing happens by itself: the test calls `tick()` and moves the clocks.
pub(super) struct TestCluster {
    nodes: Vec<ClusterNode>,
    /// Messages not delivered yet: (from, to, msg)
    in_flight: VecDeque<(usize, usize, RaftMsg<KvCommand>)>,
    /// Network group of each node, messages between groups are dropped
    groups: Vec<usize>,
}

impl TestCluster {
    /// Stops `deliver_all()` if a bug makes nodes send messages forever
    const MAX_DELIVERIES: usize = 10_000;

    pub(super) fn new(size: usize) -> Self {
        let ids: Vec<NodeId> = (0..size)
            .map(|index| format!("node{}", index).into())
            .collect();
        let now = Instant::now();
        let deadline = now + TEST_ELECTION_TIMEOUT;
        let nodes = ids
            .iter()
            .map(|own_id| {
                let peers = ids.iter().filter(|id| *id != own_id).cloned().collect();
                let (raft, _, _) = test_node(own_id.clone(), peers);
                let state = NodeRaftState::initial(raft.log_storage.persistent_state(), deadline);
                ClusterNode {
                    raft,
                    state: Some(state),
                    now,
                    committed: vec![],
                }
            })
            .collect();
        TestCluster {
            nodes,
            in_flight: VecDeque::new(),
            groups: vec![0; size],
        }
    }

    /// Cuts the network into groups: a message reaches only nodes of its own group.
    /// List every node, a node that is not listed stays in its old group.
    pub(super) fn partition(&mut self, groups: &[&[usize]]) {
        for (group, members) in groups.iter().enumerate() {
            for &index in *members {
                self.groups[index] = group;
            }
        }
    }

    /// Joins all nodes into one network again.
    pub(super) fn heal(&mut self) {
        self.groups.fill(0);
    }

    /// Moves the clock of one node just past the election timeout.
    /// A follower then starts an election on its next tick.
    pub(super) fn pass_election_timeout(&mut self, index: usize) {
        self.nodes[index].now += TEST_ELECTION_TIMEOUT + Duration::from_millis(1);
    }

    pub(super) fn tick(&mut self, index: usize) -> Result<(), LogStorageError> {
        self.step(index, Event::Tick)
    }

    /// A client sends a command to this node.
    pub(super) fn command(&mut self, index: usize, cmd: KvCommand) -> Result<(), LogStorageError> {
        self.step(index, Event::Command(cmd))
    }

    /// Delivers messages until none are left, the answers too.
    /// Drops messages between different groups, see `partition()`.
    pub(super) fn deliver_all(&mut self) -> Result<(), LogStorageError> {
        let mut deliveries = 0;
        while let Some((from, to, msg)) = self.in_flight.pop_front() {
            if self.groups[from] != self.groups[to] {
                continue;
            }
            deliveries += 1;
            assert!(
                deliveries <= Self::MAX_DELIVERIES,
                "nodes keep sending messages"
            );
            self.step(to, Event::Msg(msg))?;
        }
        Ok(())
    }

    /// Every node that thinks it is the leader: (index, term).
    pub(super) fn leaders(&self) -> Vec<(usize, Term)> {
        self.nodes
            .iter()
            .enumerate()
            .filter_map(|(index, node)| {
                let state = node.state.as_ref()?;
                let term = state.persistent_state(&node.raft.own_id).term;
                matches!(state, NodeRaftState::Leader(_)).then_some((index, term))
            })
            .collect()
    }

    /// Commands this node committed, in order.
    pub(super) fn committed(&self, index: usize) -> &[KvCommand] {
        &self.nodes[index].committed
    }

    /// All log entries of this node.
    pub(super) fn log(&self, index: usize) -> Result<Vec<Entry<KvCommand>>, LogStorageError> {
        self.nodes[index].raft.log_storage.entries(0)
    }

    /// One event for one node, in the same order as `Raft::run`.
    /// No `persist()`: memory storage has nothing to flush.
    fn step(&mut self, index: usize, event: Event<KvCommand>) -> Result<(), LogStorageError> {
        let node = &mut self.nodes[index];
        let state = node.state.take().expect("no other step runs");
        let now = node.now;
        let (new_state, output) = node.raft.tick(state, event, now, TEST_ELECTION_TIMEOUT)?;
        node.raft.save_persistent_state(&new_state)?;
        if let Some(len) = output.commit_len
            && let Some(batch) = node.raft.commit(len)?
        {
            node.committed.extend(batch.commands);
        }
        node.state = Some(new_state);

        for msg in output.msgs {
            self.send(index, msg);
        }
        Ok(())
    }

    /// Puts a message into the queue, once for each recipient.
    fn send(&mut self, from: usize, output: NodeOutput<KvCommand>) {
        let (msg, recipients): (_, Vec<usize>) = match output {
            NodeOutput::All(msg) => {
                let others = (0..self.nodes.len()).filter(|&to| to != from);
                (msg, others.collect())
            }
            NodeOutput::One((id, msg)) => (msg, vec![self.index_of(&id)]),
        };
        for to in recipients {
            self.in_flight.push_back((from, to, copy_msg(&msg)));
        }
    }

    fn index_of(&self, id: &NodeId) -> usize {
        self.nodes
            .iter()
            .position(|node| node.raft.own_id == *id)
            .unwrap_or_else(|| panic!("unknown node {}", id))
    }
}

/// RaftMsg is not Clone, so copy it through JSON, the way the UDP transport sends it.
fn copy_msg(msg: &RaftMsg<KvCommand>) -> RaftMsg<KvCommand> {
    let json = serde_json::to_string(msg).expect("msg is serializable");
    serde_json::from_str(&json).expect("msg is deserializable")
}
