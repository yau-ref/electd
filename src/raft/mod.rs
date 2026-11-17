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
use std::collections::HashMap;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::IntervalStream;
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
    // todo: this is only needed for leader, move it form here
    // and on election finished populates it with data from appendresponses
    sent_length: std::collections::HashMap<NodeId, u64>,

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

fn tick_stream() -> IntervalStream {
    // todo: consider setting interval.set_missed_tick_behavior
    let interval = interval(Duration::from_millis(HEARTBEAT_MILLIS));
    IntervalStream::new(interval)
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
        let peers: Vec<String> = cfg
            .nodes
            .iter()
            .map(|(node_id, _)| node_id.clone()) // todo: reconsider cloning
            .filter(|node_id| **node_id != cfg.id)
            .collect();
        let sent_length: HashMap<NodeId, u64> =
            peers.iter().map(|node| (node.clone(), 0 as u64)).collect();
        let ticks = tick_stream().map(|_| Event::Tick);
        let events: EventStream<C> =
            futures::stream::select(ticks, futures::stream::select(app_msgs, node_msgs)).boxed();
        Raft {
            peers,
            log_storage,
            sent_length,
            own_id: cfg.id.clone(),
            election_timeout: rand::random_range(
                ELECTION_TIMEOUT_MIN_MILLIS..=ELECTION_TIMEOUT_MAX_MILLIS,
            ),
            events: events,
            node_output,
            stm_output,
        }
    }

    // todo: this is for tests only
    pub fn new_simple(
        node_id: String,
        peers: Vec<String>,
        app_msgs: EventStream<C>,
        node_msgs: EventStream<C>,
        node_output: mpsc::Sender<NodeOutput<C>>,
        stm_output: mpsc::Sender<Vec<C>>,
        log_storage: S,
    ) -> Self {
        let sent_length: HashMap<NodeId, u64> =
            peers.iter().map(|node| (node.clone(), 0 as u64)).collect();
        Raft {
            peers,
            node_output,
            stm_output,
            log_storage,
            sent_length,
            own_id: node_id,
            election_timeout: 1000,
            events: futures::stream::select(app_msgs, node_msgs).boxed(),
        }
    }

    pub async fn run(mut self, shutdown: CancellationToken) -> Result<(), std::io::Error> {
        // stm
        let mut state = NodeRaftState::default();

        while let Some(event) = tokio::select! {
            _ = shutdown.cancelled() => None,
            event = self.events.next() => event,
        } {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", &state, event);
            }
            let (new_state, output) = self.tick(state, event, Instant::now());
            // todo: also need to persist term and vote
            // todo: handle err
            let _ = self.log_storage.persist().await;
            Self::send_output(&self.node_output, &self.stm_output, output).await;
            state = new_state
        }

        info!("raft stopped in state {}", state);
        // each event is already persisted above, this one also reports the error
        self.log_storage.persist().await
    }

    fn tick(
        &mut self,
        state: NodeRaftState,
        event: Event<C>,
        now: Instant,
    ) -> (NodeRaftState, StepOutput<C>) {
        match state {
            NodeRaftState::Leader(leader) => leader.act(self, event),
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
