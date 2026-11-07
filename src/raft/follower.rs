use super::*;

impl Raft {
    pub(super) async fn act_follower(
        &mut self,
        term: Term,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
        event: Event,
    ) -> NodeRaftState {
        match event {
            Event::Tick => {
                match leader_id {
                    None if last_heartbeat.elapsed() > Duration::from_millis(3000) => {
                        info!("No leader for too long, starting election");
                        let new_term = term + 1;
                        self.send(
                            &self.nodes,
                            RaftMsg::VoteRequest {
                                term: new_term,
                                candidate_id: self.own_id.clone(),
                            },
                        )
                        .await;
                        self.become_candidate(new_term, 1, Instant::now()) // 1 to count self
                    }
                    _ => self.become_follower(term, last_heartbeat, leader_id),
                }
            }
            Event::Msg(msg) => {
                match msg {
                    RaftMsg::VoteRequest {
                        term: suggested_term,
                        candidate_id,
                    } => {
                        // todo: check if alrady voted
                        if suggested_term <= term {
                            if let Some(node) = self.node(candidate_id) {
                                self.send_one(
                                    node,
                                    RaftMsg::VoteResponse {
                                        term: suggested_term,
                                        granted: false,
                                    },
                                )
                                .await;
                            }
                        }
                        self.become_follower(term, last_heartbeat, leader_id)
                    }
                    RaftMsg::AppendRequest {
                        leader_id: from_id,
                        term,
                        prev_log_index,
                        prev_log_term,
                        commit_index,
                        entries,
                    } => {
                        info!("Got append!");
                        self.become_follower(term, Instant::now(), leader_id)
                    }
                    _ => todo!(),
                }
            }
        }
    }
}
