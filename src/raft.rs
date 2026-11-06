use crate::stm::NodeRaftState;
use crate::types::*;
use futures::FutureExt;
use futures::{Stream, StreamExt, stream::BoxStream};
use log::{error, info};
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::time::Instant;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

// random 150ms and 300ms
const DEFAULT_INTERVAL_MILLIS: u64 = 2000;

struct Node {
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

pub struct Raft {
    socket: UdpSocket,
    nodes: Vec<Node>,
    term: u32,
    entries: Entries,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(DEFAULT_INTERVAL_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<Event>, ReceiverStream<Event>) {
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

impl Raft {
    pub async fn new(cfg: &crate::conf::ElectdConfig) -> Self {
        let now = Instant::now();
        let nodes: Vec<Node> = cfg
            .nodes
            .iter()
            .flat_map(|node_addr| node_addr.to_socket_addrs())
            .flatten()
            .map(|addr| Node {
                addr: addr,
                last_seen: now,
                leader: false,
            })
            .collect();

        let udp = tokio::net::UdpSocket::bind("127.0.0.1:8888").await.unwrap();
        // let mut buf = [0; 1024];
        info!("UDP socket bound to {}", udp.local_addr().unwrap());

        Raft {
            socket: udp,
            nodes: nodes,
            term: 0,
            entries: Entries {
                entries: vec!["hi".to_string()],
            },
        }
    }

    pub async fn act(&mut self, msgs: EventStream) -> Result<(), std::io::Error> {
        let ticks = tick_stream().map(|_| Event::Tick);
        let mut events = futures::stream::select(ticks, msgs);
        // stm
        let mut state = NodeRaftState::default();
        while let Some(event) = events.next().await {
            state = match state {
                NodeRaftState::Leader => self.act_leader(event).await,
                NodeRaftState::Candidate {
                    term,
                    votes_received,
                } => self.act_candidate(term, votes_received).await,
                NodeRaftState::Follower {
                    last_heartbeat,
                    leader_id,
                } => self.act_follower(last_heartbeat, leader_id, event).await,
            }
        }
        // todo: add proper error handling
        Ok(())
    }

    async fn act_candidate(&mut self, term: Term, votes_received: usize) -> NodeRaftState {
        todo!("impl")
    }

    async fn act_leader(&mut self, event: Event) -> NodeRaftState {
        match event {
            Event::Tick => {
                let append_request = RaftMsg::AppendRequest {
                    leader_id: "xxx".to_string(),
                    term: self.term,
                    prev_log_index: 0,
                    prev_log_term: self.term,
                    commit_index: 0,
                    entries: self.entries.entries.clone(), // do not send all entries
                };
                self.send(&self.nodes, &append_request).await
            }
            Event::Msg(_) => todo!(),
        }
        todo!()
    }

    // todo:
    // VoteRequest(candidate id, candidate term, num log entries of candidate, candidate's log term)
    // when new vote comes we check candidate term with the current one and assign the new one (even though election is not yet completed)

    // todo: election timer
    // heartbeat timeout
    async fn act_follower(
        &mut self,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
        event: Event,
    ) -> NodeRaftState {
        match event {
            Event::Tick => {
                // todo: check if leader is still valid
                // let leader = self.nodes.iter().find(|x| x.leader);
                // if let Some(leader) = leader {
                //     if leader.last_seen + Duration::from_secs(30) > Instant::now() {
                //         // todo: init election
                //     }
                // }

                // send(&state.socket, &state.nodes, "ack".to_string()).await
            }
            Event::Msg(msg) => {
                // todo: impl
                // msg can be:
                //  - tick from other node => update last_seen of the node
                //  - candidate => elect and send confirmation
                //  - election confirmation => ok

                format!("{:?}", msg);
            }
        }
        todo!()
    }

    async fn send(self: &Self, nodes: &Vec<Node>, msg: &RaftMsg) {
        let msg_text = format!("{:?}", msg);
        for node in nodes {
            info!("Sending msg {:?} to {:?}", msg_text, node.addr);
            let res = self.socket.send_to(msg_text.as_bytes(), node.addr).await;
            info!("Sent = {:?}", res)
        }
    }
}
