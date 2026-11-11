use super::*;

impl Raft {
    pub(super) fn act_candidate(
        &mut self,
        state: Candidate,
        event: Event,
        now: Instant,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        // todo: reconsider tpye casting
        if now - state.election_started > Duration::from_millis(self.election_timeout as u64) {
            info!("Restarting elections as timeout reached!");
            return (
                NodeRaftState::Follower(Follower {
                    term: state.term,
                    last_heartbeat: now,
                    leader_id: None,
                    voted_for: None,
                }),
                vec![],
            );
        }

        match event {
            Event::Msg(RaftMsg::VoteResponse {
                term: vote_term,
                granted,
            }) if vote_term == state.term && granted => {
                // todo: remember who sent votes to make sure
                // that no duplicated votes could affect elections
                let total_votes = state.votes_received + 1;
                if total_votes > (self.nodes.len() + 1) / 2 {
                    info!("Yaaay, I'm a leader now");
                    (NodeRaftState::Leader(Leader { term: state.term }), vec![])
                } else {
                    info!(
                        "Got {} votes, which is not enough, waiting for more",
                        total_votes
                    );
                    (
                        NodeRaftState::Candidate(Candidate {
                            votes_received: total_votes,
                            ..state
                        }),
                        vec![],
                    )
                }
            }
            _ => (NodeRaftState::Candidate(state), vec![]),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crate::raft::test_utils::test_raft;
    use crate::stm::{Candidate, Leader, NodeRaftState};
    use crate::types::Event;
    use crate::types::RaftMsg;

    #[tokio::test]
    async fn granted_vote_makes_candidate_leader() {
        let term = 0;
        let (mut raft, _) = test_raft(2);
        let now = Instant::now();
        let (new_state, _) = raft.act_candidate(
            Candidate {
                term,
                votes_received: 1,
                election_started: now,
            },
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: true,
            }),
            now,
        );

        assert_eq!(new_state, NodeRaftState::Leader(Leader { term }));
    }

    #[tokio::test]
    async fn denied_vote_keeps_candidate_as_candidate() {
        let term = 0;
        let (mut raft, _) = test_raft(2);

        let now = Instant::now();
        let (new_state, _) = raft.act_candidate(
            Candidate {
                term,
                votes_received: 1,
                election_started: now,
            },
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: false,
            }),
            now,
        );

        assert!(matches!(new_state, NodeRaftState::Candidate(_)));
    }

    #[tokio::test]
    async fn candidate_becomes_leader_only_after_majority_of_affirmative_votes() {
        let term = 0;
        let (mut raft, _) = test_raft(5);
        let now = Instant::now();
        let election_started = now;

        let (new_state, _) = raft.act_candidate(
            Candidate {
                term,
                votes_received: 2,
                election_started,
            },
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: true,
            }),
            now,
        );
        assert!(matches!(new_state, NodeRaftState::Candidate(_)));

        let (new_state, _) = raft.act_candidate(
            Candidate {
                term,
                votes_received: 3,
                election_started,
            },
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: true,
            }),
            now,
        );
        assert_eq!(new_state, NodeRaftState::Leader(Leader { term }));
    }
}
