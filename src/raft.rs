use crate::stm::NodeRaftState::{self, Leader};
use crate::types::Event::Tick;
use crate::types::*;
use futures::FutureExt;
use futures::{Stream, StreamExt, stream::BoxStream};
use log::{error, info};
use rand::{self, RngExt};
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::time::Instant;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

// election timeout is a random value between 150ms and 300ms
// which serves two purposes: start election when no heartbeat come from leader and
// to restart an ongoing election if it takes too long
const ELECTION_TIMEOUT_MIN_MILLIS: usize = 1500; // 150ms in the paper
const ELECTION_TIMEOUT_MAX_MILLIS: usize = 3000; // 300ms in the paper
const HEARTBEAT_MILLIS: u64 = 300; // supposed to be /10 of election timeout

struct Node {
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

pub struct Raft {
    socket: UdpSocket,
    nodes: Vec<Node>,
    entries: Entries,
    own_id: NodeId,
    election_timeout: usize,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(HEARTBEAT_MILLIS));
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
            .flat_map(|(node_addr, x)| x.to_socket_addrs())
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
            own_id: cfg.id.clone(),
            socket: udp,
            nodes: nodes,
            entries: Entries {
                entries: vec!["hi".to_string()],
            },
            election_timeout: rand::random_range(
                ELECTION_TIMEOUT_MIN_MILLIS..=ELECTION_TIMEOUT_MAX_MILLIS,
            ),
        }
    }

    pub async fn act(&mut self, msgs: EventStream) -> Result<(), std::io::Error> {
        let ticks = tick_stream().map(|_| Event::Tick);
        let mut events = futures::stream::select(ticks, msgs);
        // stm
        let mut state = NodeRaftState::default();
        while let Some(event) = events.next().await {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", &state, event);
            }
            state = match state {
                NodeRaftState::Leader { term } => self.act_leader(term, event).await,
                NodeRaftState::Candidate {
                    term,
                    votes_received,
                    election_started,
                } => {
                    self.act_candidate(term, votes_received, election_started, event)
                        .await
                }
                NodeRaftState::Follower {
                    term,
                    last_heartbeat,
                    leader_id,
                } => {
                    self.act_follower(term, last_heartbeat, leader_id, event)
                        .await
                }
            }
        }
        // todo: add proper error handling
        Ok(())
    }

    async fn act_candidate(
        &mut self,
        term: Term,
        votes_received: usize,
        election_started: Instant,
        event: Event,
    ) -> NodeRaftState {
        if election_started.elapsed() > Duration::from_millis(3000) {
            info!("Restarting elections as timeout reached!");
            return NodeRaftState::Follower {
                term,
                last_heartbeat: Instant::now(),
                leader_id: None,
            };
        }

        match event {
            Event::Msg(RaftMsg::VoteResponse {
                term: vote_term,
                granted,
            }) if vote_term == term && granted => {
                // todo: remember who sent votes to make sure
                // that no duplicated votes could affect elections
                let total_votes = votes_received + 1;
                if total_votes > (self.nodes.len() + 1) / 2 {
                    info!("Yaaay, I'm a leader now");
                    NodeRaftState::Leader { term }
                } else {
                    info!(
                        "Got {} votes, which is not enough, waiting for more",
                        total_votes
                    );
                    NodeRaftState::Candidate {
                        term: term,
                        votes_received: total_votes,
                        election_started,
                    }
                }
            }
            _ => NodeRaftState::Candidate {
                term,
                votes_received,
                election_started,
            },
        }
    }

    async fn act_leader(&mut self, term: Term, event: Event) -> NodeRaftState {
        match event {
            Event::Tick => {
                let append_request = RaftMsg::AppendRequest {
                    leader_id: self.own_id.clone(),
                    term: term,
                    prev_log_index: 0,
                    prev_log_term: term, // todo: log term should be separate entity
                    commit_index: 0,
                    entries: self.entries.entries.clone(), // do not send all entries
                };
                self.send(&self.nodes, append_request).await;
                NodeRaftState::Leader { term }
            }
            Event::Msg(_) => NodeRaftState::Leader { term },
        }
    }

    // todo:
    // VoteRequest(candidate id, candidate term, num log entries of candidate, candidate's log term)
    // when new vote comes we check candidate term with the current one and assign the new one (even though election is not yet completed)

    // todo: election timer
    // heartbeat timeout
    async fn act_follower(
        &mut self,
        term: Term,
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

                match leader_id {
                    None if last_heartbeat.elapsed() > Duration::from_millis(3000) => {
                        // init election by voting for self
                        //
                        info!("No leader for too long, starting election");
                        let new_term = term + 1;
                        self.send(&self.nodes, RaftMsg::VoteRequest { term: new_term })
                            .await;
                        NodeRaftState::Candidate {
                            term: new_term,
                            votes_received: 1, // 1 to count self
                            election_started: Instant::now(),
                        }
                    }
                    None => {
                        // info!("No leader, waiting to be reached");
                        NodeRaftState::Follower {
                            term: term,
                            last_heartbeat: last_heartbeat,
                            leader_id: leader_id,
                        }
                    }
                    Some(_) => todo!(),
                }
            }
            Event::Msg(msg) => {
                // todo: impl
                // msg can be:
                //  - tick from other node => update last_seen of the node
                //  - candidate => elect and send confirmation
                //  - election confirmation => ok

                NodeRaftState::Follower {
                    term: term,
                    last_heartbeat: last_heartbeat,
                    leader_id: leader_id,
                }
            }
        }
    }

    async fn send(self: &Self, nodes: &Vec<Node>, msg: RaftMsg) {
        let msg_text = format!("{}", msg);
        for node in nodes {
            info!("Sending msg {} to {}", msg_text, node.addr);
            self.socket
                .send_to(msg_text.as_bytes(), node.addr)
                .await
                .expect("msg should be sent");
        }
    }
}
