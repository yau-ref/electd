use super::*;

impl Raft {
    pub(super) async fn act_candidate(
        &mut self,
        term: Term,
        votes_received: usize,
        election_started: Instant,
        event: Event,
    ) -> NodeRaftState {
        if election_started.elapsed() > Duration::from_millis(3000) {
            info!("Restarting elections as timeout reached!");
            return self.become_follower(term, Instant::now(), None, None);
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
                    self.become_candidate(term, total_votes, election_started)
                }
            }
            _ => self.become_candidate(term, votes_received, election_started),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crate::raft::{NodeOutput, Raft, event_stream};
    use crate::stm::NodeRaftState;
    use crate::types::{Event, RaftMsg};
    use futures::StreamExt;

    #[tokio::test]
    async fn granted_vote_makes_candidate_leader() {
        let (_, app_msgs) = event_stream::<Event>();
        let (_, node_msgs) = event_stream::<Event>();
        let (output_sender, _) = event_stream::<NodeOutput>();

        let term = 0;
        let mut raft = Raft::new_simple(
            "node0".to_string(),
            vec!["node1".to_string(), "node2".to_string()],
            app_msgs.boxed(),
            node_msgs.boxed(),
            output_sender,
        );

        let new_state = raft
            .act_candidate(
                term,
                1,
                Instant::now(),
                Event::Msg(RaftMsg::VoteResponse {
                    term,
                    granted: true,
                }),
            )
            .await;

        assert_eq!(new_state, NodeRaftState::Leader { term });
    }

    #[tokio::test]
    async fn denied_vote_keeps_candidate_as_candidate() {
        let (_, app_msgs) = event_stream::<Event>();
        let (_, node_msgs) = event_stream::<Event>();
        let (output_sender, _) = event_stream::<NodeOutput>();

        let term = 0;
        let mut raft = Raft::new_simple(
            "node0".to_string(),
            vec!["node1".to_string(), "node2".to_string()],
            app_msgs.boxed(),
            node_msgs.boxed(),
            output_sender,
        );

        let new_state = raft
            .act_candidate(
                term,
                1,
                Instant::now(),
                Event::Msg(RaftMsg::VoteResponse {
                    term,
                    granted: false,
                }),
            )
            .await;

        assert!(matches!(new_state, NodeRaftState::Candidate { .. }));
    }

    #[tokio::test]
    async fn candidate_becomes_leader_only_after_majority_of_affirmative_votes() {
        let (_, app_msgs) = event_stream::<Event>();
        let (_, node_msgs) = event_stream::<Event>();
        let (output_sender, _) = event_stream::<NodeOutput>();

        let term = 0;
        let mut raft = Raft::new_simple(
            "node0".to_string(),
            vec![
                "node1".to_string(),
                "node2".to_string(),
                "node3".to_string(),
                "node4".to_string(),
                "node5".to_string(),
            ],
            app_msgs.boxed(),
            node_msgs.boxed(),
            output_sender,
        );
        let election_started = Instant::now();

        let new_state = raft
            .act_candidate(
                term,
                2,
                election_started,
                Event::Msg(RaftMsg::VoteResponse {
                    term,
                    granted: true,
                }),
            )
            .await;
        assert!(matches!(new_state, NodeRaftState::Candidate { .. }));

        let new_state = raft
            .act_candidate(
                term,
                3,
                election_started,
                Event::Msg(RaftMsg::VoteResponse {
                    term,
                    granted: true,
                }),
            )
            .await;
        assert_eq!(new_state, NodeRaftState::Leader { term });
    }
}
