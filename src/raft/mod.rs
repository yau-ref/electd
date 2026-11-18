mod candidate;
mod follower;
mod leader;
pub mod log_storage;
#[cfg(test)]
mod test_utils;

use crate::stm::{Candidate, Follower, Leader, NodeRaftState};
use crate::types::*;
use futures::{StreamExt, stream::BoxStream};
use log::info;
use log_storage::LogStorage;
use rand;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;

// todo: make this configurable
// election timeout is a random value between 150ms and 300ms
// which serves two purposes: start election when no heartbeat come from leader and
// to restart an ongoing election if it takes too long
const ELECTION_TIMEOUT_MIN_MILLIS: usize = 5000; // 150ms in the paper
const ELECTION_TIMEOUT_MAX_MILLIS: usize = 6000; // 300ms in the paper
const HEARTBEAT_MILLIS: u64 = 3000; // supposed to be /10 of election timeout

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

/// What a single step of the state machine produced.
#[derive(Debug)]
pub struct StepOutput<C> {
    // messages for other nodes
    pub msgs: Vec<NodeOutput<C>>,
    // commands that just became committed, in log order
    pub committed: Vec<C>,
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
    pub fn msgs(msgs: Vec<NodeOutput<C>>) -> Self {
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

    pub async fn run(mut self, shutdown: CancellationToken) -> Result<(), std::io::Error> {
        let mut state = self.initial_state(Instant::now());

        // todo: consider setting interval.set_missed_tick_behavior
        let mut ticks = interval(Duration::from_millis(HEARTBEAT_MILLIS));

        while let Some(event) = tokio::select! {
            _ = shutdown.cancelled() => None,
            _ = ticks.tick() => Some(Event::Tick),
            event = self.events.next() => event,
        } {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", &state, event);
            }
            let (new_state, output) = self.tick(state, event, Instant::now());
            // todo: add error handling
            let _ = self.persist_state_and_log(&new_state).await;
            Self::send_output(&self.node_output, &self.stm_output, output).await;
            state = new_state
        }

        info!("raft stopped in state {}", state);
        // each event is already persisted above, this one also reports the error
        self.log_storage.persist().await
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
    ) -> Result<(), std::io::Error> {
        self.save_persistent_state(&new_state);
        // todo handle it
        self.log_storage.persist().await
    }

    fn save_persistent_state(&mut self, state: &NodeRaftState) {
        let new_state = state.persistent_state(&self.own_id);
        if &new_state != self.log_storage.persistent_state() {
            self.log_storage.set_persistent_state(new_state);
        }
    }

    fn tick(
        &mut self,
        state: NodeRaftState,
        event: Event<C>,
        now: Instant,
    ) -> (NodeRaftState, StepOutput<C>) {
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
    ) {
        let StepOutput { msgs, committed } = output;
        if !committed.is_empty() {
            // todo: handle err
            let _ = stm_output.send(committed).await;
        }
        for msg in msgs {
            // todo: handle err
            let _ = node_output.send(msg).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crate::raft::NodeOutput;
    use crate::raft::log_storage::LogStorage;
    use crate::raft::test_utils::test_raft;
    use crate::types::{Event, PersistentState, RaftMsg};

    #[test]
    fn restarted_node_does_not_vote_twice_in_same_term() {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();
        // before the restart the node voted for node1 in term 5
        raft.log_storage.set_persistent_state(PersistentState {
            term: 5,
            vote: Some("node1".into()),
        });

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
        );

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                term: 5,
                granted: false,
            }))] if &**recipient == "node2"
        ));
    }
}
