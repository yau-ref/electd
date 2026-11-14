mod candidate;
mod follower;
mod leader;
use serde_json;
pub mod log_storage;
#[cfg(test)]
mod test_utils;

use crate::stm::{Candidate, Follower, Leader, NodeRaftState};
use crate::{conf, types::*};
use futures::{StreamExt, stream::BoxStream};
use log::{debug, error, info};
use log_storage::LogStorage;
use rand;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

// election timeout is a random value between 150ms and 300ms
// which serves two purposes: start election when no heartbeat come from leader and
// to restart an ongoing election if it takes too long
const ELECTION_TIMEOUT_MIN_MILLIS: usize = 5000; // 150ms in the paper
const ELECTION_TIMEOUT_MAX_MILLIS: usize = 6000; // 300ms in the paper
const HEARTBEAT_MILLIS: u64 = 3000; // supposed to be /10 of election timeout

pub struct Node {
    pub id: NodeId,
    pub addr: SocketAddr,
}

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

pub fn event_stream<S: Send>() -> (mpsc::Sender<S>, ReceiverStream<S>) {
    // todo: replace magic number
    // todo: handle what happens when its empty
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

pub fn node_udp_output<C: Command>(
    socket: Arc<UdpSocket>,
    nodes: &Vec<Node>,
) -> (
    mpsc::Sender<NodeOutput<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (node_output, node_output_stream) = event_stream::<NodeOutput<C>>();
    let out_hanlder = handle_node_output(socket, nodes, node_output_stream);
    (node_output, out_hanlder)
}

async fn handle_node_output<C: Command>(
    socket: Arc<UdpSocket>,
    nodes: &Vec<Node>,
    mut node_output_stream: ReceiverStream<NodeOutput<C>>,
) -> Result<(), std::io::Error> {
    while let Some(out) = node_output_stream.next().await {
        match out {
            NodeOutput::All(msg) => {
                for node in nodes {
                    send_to_node(&socket, &msg, node).await;
                }
            }
            NodeOutput::One((node_id, msg)) => {
                match nodes.iter().find(|node| node.id == *node_id) {
                    Some(node) => send_to_node(&socket, &msg, node).await,
                    None => error!("Cannot send msg to unknown node {}", node_id),
                }
            }
        }
    }

    Ok(())
}

pub fn state_machine_output<C: Command>() -> (
    mpsc::Sender<Vec<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (stm_output, stm_output_stream) = event_stream::<Vec<C>>();
    let out_handler = handle_state_machine_output(stm_output_stream);
    (stm_output, out_handler)
}

async fn handle_state_machine_output<C: Command>(
    mut stm_output_stream: ReceiverStream<Vec<C>>,
) -> Result<(), std::io::Error> {
    while let Some(cmds) = stm_output_stream.next().await {
        // todo: apply to the state machine
        info!("\x1b[32mCommitted {:?}\x1b[0m", cmds);
    }

    Ok(())
}

async fn send_to_node<C: Command>(socket: &Arc<UdpSocket>, msg: &RaftMsg<C>, node: &Node) {
    debug!("Sending msg {} to {}", msg, node.addr);
    // todo: handle err
    let bytes = serde_json::to_vec(msg).unwrap();
    socket
        .send_to(bytes.as_slice(), node.addr)
        .await
        .expect("msg should be sent");
}

pub fn node_events_stream<C: Command>(
    socket: Arc<UdpSocket>,
) -> (
    ReceiverStream<Event<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (sender, node_msgs) = event_stream::<Event<C>>();
    let events_future = node_events(sender, socket);
    (node_msgs, events_future)
}

async fn node_events<C: Command>(
    sender: mpsc::Sender<Event<C>>,
    socket: Arc<UdpSocket>,
) -> Result<(), std::io::Error> {
    let mut buf: [u8; 4096] = [0; 4096];
    // todo: consider using tokio_util::sync::CancellationToken to graceful shutdown and error handling
    while let Ok(len) = socket.recv(&mut buf).await {
        // todo: err handle
        let msg: RaftMsg<C> = serde_json::from_slice(&buf[..len]).unwrap();
        // todo: err handle
        let _ = sender.send(Event::Msg(msg)).await;
    }
    Ok(())
}

pub fn parse_node_addr(node_address: &String) -> SocketAddr {
    // todo: make it better
    node_address
        .to_socket_addrs()
        .expect("parsed result")
        .next()
        .unwrap()
}

pub async fn node_socket(cfg: &conf::ElectdConfig) -> UdpSocket {
    let this_node_addr = cfg
        .nodes
        .get(&cfg.id)
        .expect("node id should be in the list of nodes");

    let udp = tokio::net::UdpSocket::bind(this_node_addr).await.unwrap();
    info!("UDP socket bound to {}", udp.local_addr().unwrap());
    udp
}

impl<C: Command, S: LogStorage<C>> Raft<C, S> {
    pub async fn new(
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

    pub async fn act(&mut self) -> Result<(), std::io::Error> {
        // stm
        let mut state = NodeRaftState::default();
        while let Some(event) = self.events.next().await {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", &state, event);
            }
            let (new_state, output) = self.tick(state, event, Instant::now());
            self.send_output(output).await;
            state = new_state
        }
        // todo: add proper error handling and join
        Ok(())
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

    // todo: there are too many awaits here
    async fn send_output(self: &Self, output: StepOutput<C>) {
        let StepOutput { msgs, committed } = output;
        if !committed.is_empty() {
            // todo: handle err
            let _ = self.stm_output.send(committed).await;
        }
        for msg in msgs {
            // todo: consider using try_send
            // todo: handle err
            let _ = self.node_output.send(msg).await;
        }
    }
}
