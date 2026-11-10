use super::*;

impl Raft {
    pub(super) fn act_follower(
        &self,
        term: Term,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
        voted_for: Option<(Term, NodeId)>,
        event: Event,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        match event {
            Event::Tick => {
                match leader_id {
                    _ if last_heartbeat.elapsed()
                    // todo: don't like this casting
                        > Duration::from_millis(self.election_timeout as u64) =>
                    {
                        let new_term = term + 1;
                        info!(
                            "No leader for too long, starting election, term = {}",
                            new_term
                        );
                        (
                            self.become_candidate(new_term, 1, Instant::now()), // 1 to count self
                            vec![NodeOutput::All(RaftMsg::VoteRequest {
                                term: new_term,
                                candidate_id: self.own_id.clone(),
                            })],
                        )
                    }
                    _ => (
                        self.become_follower(term, last_heartbeat, leader_id, voted_for),
                        vec![],
                    ),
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

                    // clone, as candidate_id is moved into new_voted_for below
                    let response = NodeOutput::One((
                        candidate_id.clone(),
                        RaftMsg::VoteResponse {
                            term: suggested_term,
                            granted: agreed,
                        },
                    ));

                    let new_voted_for = if !agreed {
                        voted_for
                    } else {
                        Some((suggested_term, candidate_id))
                    };

                    (
                        self.become_follower(term, Instant::now(), leader_id, new_voted_for),
                        vec![response],
                    )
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
                        info!("Got new leader = {:?}, term = {}", &sender, suggested_term);
                        (Some(sender.clone()), suggested_term, None)
                    } else {
                        (leader_id, term, voted_for)
                    };

                    let accepted = suggested_term == term && leader_id.as_ref() == Some(&sender);

                    info!("Got new entries: ");
                    for entry in entries {
                        info!("Entry = {:?}", entry);
                    }

                    let response = NodeOutput::One((
                        sender,
                        RaftMsg::AppendResponse {
                            term: suggested_term,
                            accepted,
                        },
                    ));
                    let last_heartbeat = if accepted {
                        Instant::now()
                    } else {
                        last_heartbeat
                    };
                    (
                        self.become_follower(term, last_heartbeat, leader_id, voted_for),
                        vec![response],
                    )
                }
                _ => (
                    self.become_follower(term, last_heartbeat, leader_id, voted_for),
                    vec![],
                ),
            },
            Event::Command(cmd) => {
                info!("Received cmd {:?}", cmd);
                (
                    self.become_follower(term, last_heartbeat, leader_id, voted_for),
                    vec![],
                )
            }
        }
    }
}

// todo: add tests here, consider how to handle Instant
