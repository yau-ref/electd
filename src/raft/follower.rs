use super::*;

impl Raft {
    pub(super) async fn act_follower(
        &mut self,
        term: Term,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
        voted_for: Option<(Term, NodeId)>,
        event: Event,
    ) -> NodeRaftState {
        match event {
            Event::Tick => {
                match leader_id {
                    None if last_heartbeat.elapsed() > Duration::from_millis(3000) => {
                        info!("No leader for too long, starting election");
                        let new_term = term + 1;
                        self.send_all(RaftMsg::VoteRequest {
                            term: new_term,
                            candidate_id: self.own_id.clone(),
                        })
                        .await;
                        self.become_candidate(new_term, 1, Instant::now()) // 1 to count self
                    }
                    _ => self.become_follower(term, last_heartbeat, leader_id, voted_for),
                }
            }
            Event::Msg(msg) => match msg {
                RaftMsg::VoteRequest {
                    term: suggested_term,
                    candidate_id,
                } => {
                    let term_is_okay = suggested_term > term;

                    let no_contradicting_vote =
                        voted_for.clone().map_or(true, |(old_term, candidate)| {
                            (suggested_term > old_term)
                                || (suggested_term == old_term && candidate == candidate_id)
                        });

                    let agreed = term_is_okay && no_contradicting_vote;

                    self.send(
                        &candidate_id,
                        RaftMsg::VoteResponse {
                            term: suggested_term,
                            granted: agreed,
                        },
                    )
                    .await;

                    let new_voted_for = if !agreed {
                        voted_for
                    } else {
                        Some((suggested_term, candidate_id))
                    };

                    self.become_follower(term, last_heartbeat, leader_id, new_voted_for)
                }
                RaftMsg::AppendRequest {
                    leader_id: sender,
                    term,
                    prev_log_index,
                    prev_log_term,
                    commit_index,
                    entries,
                } => {
                    info!("Got append!");
                    if leader_id.is_some_and(|leader| leader == sender) {
                        self.send(
                            &sender,
                            RaftMsg::AppendResponse {
                                term,
                                accepted: true,
                            },
                        )
                        .await;
                    }
                    self.become_follower(term, Instant::now(), leader_id, voted_for)
                }
                _ => self.become_follower(term, last_heartbeat, leader_id, voted_for),
            },
            Event::Command(cmd) => {
                info!("Received cmd {:?}", cmd);
                self.become_follower(term, last_heartbeat, leader_id, voted_for)
            }
        }
    }
}
