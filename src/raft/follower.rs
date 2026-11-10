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
                    _ if last_heartbeat.elapsed() > Duration::from_millis(3000) => {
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

                    self.become_follower(term, Instant::now(), leader_id, new_voted_for)
                }
                RaftMsg::AppendRequest {
                    leader_id: sender,
                    term: suggested_term,
                    prev_log_index,
                    prev_log_term,
                    commit_index,
                    entries,
                } => {
                    let (leader_id, term, voted_for) = if suggested_term > term {
                        info!("Election finished, leader is {:?}", &sender);
                        (Some(sender.clone()), suggested_term, None)
                    } else {
                        (leader_id, term, voted_for)
                    };

                    let accepted = suggested_term == term && leader_id.as_ref() == Some(&sender);
                    println!(
                        "XXXA {} - {} - {}",
                        suggested_term,
                        term,
                        suggested_term == term
                    );
                    println!("XXXB {:?} {:?}", leader_id.as_ref(), Some(&sender));

                    self.send(
                        &sender,
                        RaftMsg::AppendResponse {
                            term: suggested_term,
                            accepted,
                        },
                    )
                    .await;
                    let last_heartbeat = if accepted {
                        Instant::now()
                    } else {
                        last_heartbeat
                    };
                    self.become_follower(term, last_heartbeat, leader_id, voted_for)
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
