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
                    self.become_candidate(term, total_votes, election_started)
                }
            }
            _ => self.become_candidate(term, votes_received, election_started),
        }
    }
}
