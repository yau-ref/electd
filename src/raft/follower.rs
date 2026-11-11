use super::*;

impl Raft {
    pub(super) fn act_follower(
        &self,
        term: Term,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
        voted_for: Option<(Term, NodeId)>,
        event: Event,
        now: Instant,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        match event {
            Event::Tick => {
                match leader_id {
                    _ if now - last_heartbeat
                    // todo: don't like this casting
                        > Duration::from_millis(self.election_timeout as u64) =>
                    {
                        let new_term = term + 1;
                        info!(
                            "No leader for too long, starting election, term = {}",
                            new_term
                        );
                        (
                            self.become_candidate(new_term, 1, now), // 1 to count self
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
                    let term_is_okay = suggested_term >= term;

                    let no_contradicting_vote =
                        voted_for.clone().map_or(true, |(old_term, candidate)| {
                            (suggested_term > old_term)
                                || (suggested_term == old_term && candidate == candidate_id)
                        });

                    let agreed = term_is_okay && no_contradicting_vote;
                    let new_term = term.max(suggested_term);

                    // clone, as candidate_id is moved into new_voted_for below
                    let response = NodeOutput::One((
                        candidate_id.clone(),
                        RaftMsg::VoteResponse {
                            term: new_term,
                            granted: agreed,
                        },
                    ));

                    let new_voted_for = if !agreed {
                        voted_for
                    } else {
                        Some((suggested_term, candidate_id))
                    };

                    (
                        self.become_follower(new_term, now, leader_id, new_voted_for),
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
                    let last_heartbeat = if accepted { now } else { last_heartbeat };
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

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use crate::raft::NodeOutput;
    use crate::raft::test_utils::test_raft;
    use crate::stm::NodeRaftState;
    use crate::types::{Event, RaftMsg};

    #[test]
    fn follower_becomes_candidate_after_heartbeat_timeout() {
        let term = 0;
        let (raft, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) =
            raft.act_follower(term, now, Some("node1".to_string()), None, Event::Tick, now);

        assert!(matches!(new_state, NodeRaftState::Follower { .. }));
        assert!(out.is_empty());

        let last_heartbeat = now - Duration::from_millis(raft.election_timeout as u64 + 1);

        let (new_state, out) = raft.act_follower(
            term,
            last_heartbeat,
            Some("node1".to_string()),
            None,
            Event::Tick,
            now,
        );

        assert!(matches!(
            new_state,
            NodeRaftState::Candidate { term: 1, .. }
        ));
        assert!(matches!(
            out.as_slice(),
            [NodeOutput::All(RaftMsg::VoteRequest {
                term: 1,
                candidate_id,
            })] if candidate_id == "node0"
        ));
    }

    #[test]
    fn follower_grants_vote_request_for_newer_term() {
        let (raft, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = raft.act_follower(
            0,
            now,
            None,
            None,
            Event::Msg(RaftMsg::VoteRequest {
                term: 1,
                candidate_id: "node1".to_string(),
            }),
            now,
        );

        assert!(matches!(
            out.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                term: 1,
                granted: true,
            }))] if recipient == "node1"
        ));
    }

    #[test]
    fn follower_refuses_vote_request_for_older_term() {
        let (raft, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = raft.act_follower(
            1,
            now,
            None,
            None,
            Event::Msg(RaftMsg::VoteRequest {
                term: 0,
                candidate_id: "node1".to_string(),
            }),
            now,
        );

        assert!(matches!(
            out.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                term: 1,
                granted: false,
            }))] if recipient == "node1"
        ));
    }

    #[test]
    fn follower_declines_vote_request_after_voting_for_another_node() {
        let (raft, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = raft.act_follower(
            1,
            now,
            None,
            Some((1, "node1".to_string())),
            Event::Msg(RaftMsg::VoteRequest {
                term: 1,
                candidate_id: "node2".to_string(),
            }),
            now,
        );

        assert!(matches!(
            out.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                term: 1,
                granted: false,
            }))] if recipient == "node2"
        ));
    }
}
